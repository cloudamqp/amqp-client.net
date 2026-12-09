using System;

namespace CloudAMQP.Amqp;

/// <summary>Base class for all errors from this library.</summary>
public class AmqpException : Exception
{
    /// <summary>Creates an exception.</summary>
    public AmqpException() { }

    /// <summary>Creates an exception with a message.</summary>
    public AmqpException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public AmqpException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>The peer sent bytes that break the AMQP protocol.</summary>
public class AmqpProtocolException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public AmqpProtocolException() { }

    /// <summary>Creates an exception with a message.</summary>
    public AmqpProtocolException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public AmqpProtocolException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>
    /// The reply code of the connection.close that the client sends: 501 FRAME_ERROR or 505
    /// UNEXPECTED_FRAME.
    /// </summary>
    internal ushort ReplyCode { get; init; } = 505;
}

/// <summary>The connection is closed, by the broker, the client or a network error.</summary>
public class ConnectionClosedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public ConnectionClosedException() { }

    /// <summary>Creates an exception with a message.</summary>
    public ConnectionClosedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public ConnectionClosedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a close method.</summary>
    public ConnectionClosedException(
        ushort replyCode,
        string replyText,
        ushort classId,
        ushort methodId
    )
        : base(Describe("Connection", replyCode, replyText, classId, methodId))
    {
        ReplyCode = replyCode;
        ReplyText = replyText;
        ClassId = classId;
        MethodId = methodId;
    }

    /// <summary>
    /// AMQP reply code, for example 320 (CONNECTION_FORCED). 0 if closed by a network error.
    /// </summary>
    public ushort ReplyCode { get; }

    /// <summary>Reply text from the broker.</summary>
    public string ReplyText { get; } = "";

    /// <summary>Class ID of the method that caused the close, or 0.</summary>
    public ushort ClassId { get; }

    /// <summary>Method ID of the method that caused the close, or 0.</summary>
    public ushort MethodId { get; }

    internal static string Describe(
        string what,
        ushort code,
        string text,
        ushort classId,
        ushort methodId
    ) =>
        classId == 0
            ? $"{what} closed ({code}) {text}"
            : $"{what} closed ({code}) {text} ({classId}/{methodId})";
}

/// <summary>
/// The TLS handshake failed, for example because the broker's certificate is not valid. The
/// message gives the reason, and the inner exception is the
/// <see cref="System.Security.Authentication.AuthenticationException"/> of the handshake.
/// </summary>
public class TlsAuthenticationException : ConnectionClosedException
{
    /// <summary>Creates an exception.</summary>
    public TlsAuthenticationException() { }

    /// <summary>Creates an exception with a message.</summary>
    public TlsAuthenticationException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public TlsAuthenticationException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>
/// The channel is closed. Often the broker closes it because of an error, for example 404
/// NOT_FOUND.
/// </summary>
public class ChannelClosedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public ChannelClosedException() { }

    /// <summary>Creates an exception with a message.</summary>
    public ChannelClosedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public ChannelClosedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a close method.</summary>
    public ChannelClosedException(
        ushort channelId,
        ushort replyCode,
        string replyText,
        ushort classId,
        ushort methodId
    )
        : base(
            ConnectionClosedException.Describe(
                $"Channel {channelId}",
                replyCode,
                replyText,
                classId,
                methodId
            )
        )
    {
        ChannelId = channelId;
        ReplyCode = replyCode;
        ReplyText = replyText;
        ClassId = classId;
        MethodId = methodId;
    }

    /// <summary>Channel ID.</summary>
    public ushort ChannelId { get; }

    /// <summary>
    /// AMQP reply code, for example 404 (NOT_FOUND) or 406 (PRECONDITION_FAILED).
    /// </summary>
    public ushort ReplyCode { get; }

    /// <summary>Reply text from the broker.</summary>
    public string ReplyText { get; } = "";

    /// <summary>Class ID of the method that caused the close, or 0.</summary>
    public ushort ClassId { get; }

    /// <summary>Method ID of the method that caused the close, or 0.</summary>
    public ushort MethodId { get; }

    /// <summary>
    /// How many publishes were written and not confirmed when the channel closed, on the exception
    /// that one of them gets. 0 on every other exception.
    /// </summary>
    internal int UnconfirmedPublishes { get; init; }
}

/// <summary>
/// The publish channel of an <see cref="AmqpClient"/> closed after the message was sent and before
/// the broker confirmed it. The broker may or may not have the message. The close can come from
/// another publish on the same channel. <see cref="Exception.InnerException"/> has the reason.
/// </summary>
/// <remarks>
/// Publish the message again if duplicates are acceptable, or if the consumer is idempotent.
/// </remarks>
public class PublishOutcomeUnknownException : ChannelClosedException
{
    /// <summary>Creates an exception.</summary>
    public PublishOutcomeUnknownException() { }

    /// <summary>Creates an exception with a message.</summary>
    public PublishOutcomeUnknownException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public PublishOutcomeUnknownException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>The broker did not confirm a published message (basic.nack).</summary>
public class PublishNackedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public PublishNackedException()
        : base("The broker nacked the message") { }

    /// <summary>Creates an exception with a message.</summary>
    public PublishNackedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public PublishNackedException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>
/// The broker returned a mandatory message (basic.return), for example with 312 (NO_ROUTE) because
/// no queue is bound for its routing key, and then confirmed it.
/// </summary>
public class PublishReturnedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public PublishReturnedException()
        : base("The broker returned the message") { }

    /// <summary>Creates an exception with a message.</summary>
    public PublishReturnedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public PublishReturnedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a basic.return.</summary>
    public PublishReturnedException(
        ushort replyCode,
        string replyText,
        string exchange,
        string routingKey
    )
        : base(
            $"The broker returned the message to exchange '{exchange}', routing key "
                + $"'{routingKey}': ({replyCode}) {replyText}"
        )
    {
        ReplyCode = replyCode;
        ReplyText = replyText;
        Exchange = exchange;
        RoutingKey = routingKey;
    }

    /// <summary>Reply code, for example 312 (NO_ROUTE).</summary>
    public ushort ReplyCode { get; }

    /// <summary>Reply text, for example NO_ROUTE.</summary>
    public string ReplyText { get; } = "";

    /// <summary>Exchange the message was published to.</summary>
    public string Exchange { get; } = "";

    /// <summary>Routing key the message was published with.</summary>
    public string RoutingKey { get; } = "";
}

/// <summary>
/// The properties of a message could not be decoded, or its body could not be decoded, decrypted
/// or deserialized.
/// </summary>
public class MessageDecodeException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public MessageDecodeException() { }

    /// <summary>Creates an exception with a message.</summary>
    public MessageDecodeException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public MessageDecodeException(string message, Exception innerException)
        : base(message, innerException) { }
}
