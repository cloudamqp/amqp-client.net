using System;
using Microsoft.Extensions.Logging;

namespace CloudAMQP.Amqp;

internal static partial class Log
{
    [LoggerMessage(1, LogLevel.Information, "AMQP client connected to {Broker}")]
    public static partial void Connected(ILogger logger, string broker);

    [LoggerMessage(2, LogLevel.Warning, "AMQP connection lost: {Reason}")]
    public static partial void ConnectionLost(ILogger logger, string reason);

    [LoggerMessage(3, LogLevel.Warning, "AMQP reconnect attempt {Attempt} failed: {Reason}")]
    public static partial void ReconnectFailed(ILogger logger, int attempt, string reason);

    [LoggerMessage(4, LogLevel.Error, "AMQP client gave up after {Attempts} reconnect attempts")]
    public static partial void GaveUp(ILogger logger, Exception error, int attempts);

    [LoggerMessage(5, LogLevel.Error, "OnConnected callback failed")]
    public static partial void OnConnectedFailed(ILogger logger, Exception error);

    [LoggerMessage(6, LogLevel.Error, "Could not restore {Item} after reconnect")]
    public static partial void RestoreFailed(ILogger logger, Exception error, string item);

    [LoggerMessage(
        7,
        LogLevel.Warning,
        "Subscription on {Queue} cancelled by the broker: {Reason}"
    )]
    public static partial void SubscriptionCancelled(ILogger logger, string queue, string reason);

    [LoggerMessage(8, LogLevel.Error, "Handler for queue {Queue} failed on message {DeliveryTag}")]
    public static partial void HandlerFailed(
        ILogger logger,
        Exception error,
        string queue,
        ulong deliveryTag
    );

    [LoggerMessage(9, LogLevel.Debug, "Could not settle message on {Queue}: {Reason}")]
    public static partial void SettleFailed(ILogger logger, string queue, string reason);

    [LoggerMessage(10, LogLevel.Error, "OnError callback for queue {Queue} failed")]
    public static partial void OnErrorFailed(ILogger logger, Exception error, string queue);

    [LoggerMessage(
        11,
        LogLevel.Error,
        "AMQP reconnect attempt {Attempt} failed with an unexpected error"
    )]
    public static partial void ReconnectFailedUnexpectedly(
        ILogger logger,
        Exception error,
        int attempt
    );

    [LoggerMessage(12, LogLevel.Error, "OnFailed callback failed")]
    public static partial void OnFailedFailed(ILogger logger, Exception error);

    [LoggerMessage(
        13,
        LogLevel.Warning,
        "Handlers still running after {Timeout}; closing the connection under them"
    )]
    public static partial void StopTimedOut(ILogger logger, TimeSpan timeout);

    [LoggerMessage(14, LogLevel.Error, "A callback on the client's cancellation token failed")]
    public static partial void CancelCallbackFailed(ILogger logger, Exception error);

    [LoggerMessage(
        15,
        LogLevel.Warning,
        "Subscription on {Queue} lost its channel, consuming again on a new one: {Reason}"
    )]
    public static partial void SubscriptionChannelClosed(
        ILogger logger,
        string queue,
        string reason
    );

    [LoggerMessage(16, LogLevel.Error, "Could not resume the subscription on {Queue}, it stopped")]
    public static partial void SubscriptionResumeFailed(
        ILogger logger,
        Exception error,
        string queue
    );

    [LoggerMessage(
        17,
        LogLevel.Warning,
        "Subscription on {Queue} was refused, trying again: {Reason}"
    )]
    public static partial void SubscriptionResumeRefused(
        ILogger logger,
        string queue,
        string reason
    );

    [LoggerMessage(
        18,
        LogLevel.Warning,
        "Could not delete queue {Queue} that lost its last subscription in the reconnect: {Reason}"
    )]
    public static partial void StaleQueueNotDeleted(ILogger logger, string queue, string reason);

    [LoggerMessage(
        19,
        LogLevel.Warning,
        "TLS certificate verification is off (VerifyPeer is false), the client accepts any certificate from {Broker}"
    )]
    public static partial void PeerNotVerified(ILogger logger, string broker);

    [LoggerMessage(20, LogLevel.Error, "AMQP reconnect attempt {Attempt} failed: {Reason}")]
    public static partial void TlsAuthenticationFailed(ILogger logger, int attempt, string reason);

    [LoggerMessage(
        21,
        LogLevel.Warning,
        "Subscription on stream {Queue} leaves the offset to the broker's automatic offset tracking with a prefetch of {Prefetch}. An ack stores the offset of the last message delivered, so after a reconnect it can skip messages that were delivered but not handled. Use a prefetch of 1, or give x-stream-offset without x-stream-automatic-offset-tracking to let the client track the offset."
    )]
    public static partial void StreamOffsetTrackingPrefetch(
        ILogger logger,
        string queue,
        ushort prefetch
    );

    [LoggerMessage(
        22,
        LogLevel.Warning,
        "Could not send a new password on the AMQP connection, attempt {Attempt} failed"
    )]
    public static partial void CredentialsRefreshFailed(
        ILogger logger,
        Exception error,
        int attempt
    );

    [LoggerMessage(
        23,
        LogLevel.Warning,
        "The broker returned a message to exchange '{Exchange}', routing key '{RoutingKey}': ({ReplyCode}) {ReplyText}"
    )]
    public static partial void MessageReturned(
        ILogger logger,
        string exchange,
        string routingKey,
        ushort replyCode,
        string replyText
    );

    [LoggerMessage(24, LogLevel.Error, "AMQP event handler failed")]
    public static partial void EventHandlerFailed(ILogger logger, Exception error);
}
