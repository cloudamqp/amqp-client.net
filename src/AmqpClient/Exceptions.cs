using System;

namespace CloudAMQP.Amqp;

/// <summary>Base class for all errors from this library.</summary>
public class AmqpException : Exception
{
    /// <summary>Creates an exception.</summary>
    public AmqpException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public AmqpException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public AmqpException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>The peer sent bytes that break the AMQP protocol.</summary>
public class AmqpProtocolException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public AmqpProtocolException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public AmqpProtocolException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public AmqpProtocolException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>
    /// The reply code of the <c>connection.close</c> that the client sends: 501 FRAME_ERROR or
    /// 505 UNEXPECTED_FRAME.
    /// </summary>
    internal ushort ReplyCode { get; init; } = 505;
}

/// <summary>The connection is closed, by the broker, the client or a network error.</summary>
public class ConnectionClosedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public ConnectionClosedException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public ConnectionClosedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public ConnectionClosedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a <c>connection.close</c> method.</summary>
    /// <param name="replyCode">AMQP reply code.</param>
    /// <param name="replyText">Reply text from the broker.</param>
    /// <param name="classId">Class ID of the method that caused the close, or 0.</param>
    /// <param name="methodId">Method ID of the method that caused the close, or 0.</param>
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
/// The TLS handshake failed, for example because the broker's certificate is not valid.
/// </summary>
/// <remarks>
/// The message gives the reason. The inner exception is the
/// <see cref="System.Security.Authentication.AuthenticationException"/> of the handshake.
/// </remarks>
public class TlsAuthenticationException : ConnectionClosedException
{
    /// <summary>Creates an exception.</summary>
    public TlsAuthenticationException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public TlsAuthenticationException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public TlsAuthenticationException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>The channel is closed, by the broker or the client.</summary>
/// <remarks>
/// Often the broker closes the channel because of an error, for example 404 (NOT_FOUND).
/// </remarks>
public class ChannelClosedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public ChannelClosedException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public ChannelClosedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public ChannelClosedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a <c>channel.close</c> method.</summary>
    /// <param name="channelId">ID of the closed channel.</param>
    /// <param name="replyCode">AMQP reply code.</param>
    /// <param name="replyText">Reply text from the broker.</param>
    /// <param name="classId">Class ID of the method that caused the close, or 0.</param>
    /// <param name="methodId">Method ID of the method that caused the close, or 0.</param>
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
/// the broker confirmed it.
/// </summary>
/// <remarks>
/// <para>
/// The broker may or may not have the message. The close can come from another publish on the
/// same channel. <see cref="Exception.InnerException"/> has the reason.
/// </para>
/// <para>
/// Publish the message again if duplicates are acceptable, or if the consumer is idempotent.
/// </para>
/// </remarks>
public class PublishOutcomeUnknownException : ChannelClosedException
{
    /// <summary>Creates an exception.</summary>
    public PublishOutcomeUnknownException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public PublishOutcomeUnknownException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public PublishOutcomeUnknownException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>The broker did not confirm a published message (<c>basic.nack</c>).</summary>
public class PublishNackedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public PublishNackedException()
        : base("The broker nacked the message") { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public PublishNackedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public PublishNackedException(string message, Exception innerException)
        : base(message, innerException) { }
}

/// <summary>
/// The broker returned a mandatory message with <c>basic.return</c>, and then confirmed it.
/// </summary>
/// <remarks>
/// For example, the broker returns the message with 312 (NO_ROUTE) when no queue is bound for its
/// routing key.
/// </remarks>
public class PublishReturnedException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public PublishReturnedException()
        : base("The broker returned the message") { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public PublishReturnedException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public PublishReturnedException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>Creates an exception from a <c>basic.return</c>.</summary>
    /// <param name="replyCode">Reply code, for example 312 (NO_ROUTE).</param>
    /// <param name="replyText">Reply text, for example NO_ROUTE.</param>
    /// <param name="exchange">Exchange the message was published to.</param>
    /// <param name="routingKey">Routing key the message was published with.</param>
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
/// The client could not decode the properties of a message, or could not decode, decrypt or
/// deserialize its body.
/// </summary>
public class MessageDecodeException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public MessageDecodeException() { }

    /// <summary>Creates an exception with a message.</summary>
    /// <param name="message">The error message.</param>
    public MessageDecodeException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The exception that caused this exception.</param>
    public MessageDecodeException(string message, Exception innerException)
        : base(message, innerException) { }
}
