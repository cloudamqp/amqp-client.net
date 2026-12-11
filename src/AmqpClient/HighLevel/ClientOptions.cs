using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace CloudAMQP.Amqp;

/// <summary>Settings for <see cref="AmqpClient"/>.</summary>
public sealed record ClientOptions
{
    /// <summary>Logger for connection events and consumer errors.</summary>
    public ILogger? Logger { get; init; }

    /// <summary>
    /// Runs after every connect and reconnect, after the recorded topology and subscriptions are
    /// restored.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A subscription that the broker refused can still be trying to start again. The client is
    /// usable inside the callback. The token is cancelled when the client stops. Exceptions are
    /// logged.
    /// </para>
    /// <para>
    /// If the connection drops while the callback runs, client calls inside it throw
    /// <see cref="ConnectionClosedException"/> instead of waiting for the reconnect. The client
    /// reconnects when the callback returns, and then runs it again.
    /// </para>
    /// </remarks>
    public Func<AmqpClient, CancellationToken, Task>? OnConnected { get; init; }

    /// <summary>
    /// Runs when the client stops reconnecting because <see cref="MaxRetries"/> is reached.
    /// </summary>
    /// <remarks>
    /// The client is stopped by then, and its subscriptions end with a
    /// <see cref="ConnectionClosedException"/>. The client awaits the task, and
    /// <see cref="AmqpClient.StopAsync"/> waits for it. Exceptions are logged.
    /// </remarks>
    public Func<Exception, Task>? OnFailed { get; init; }

    /// <summary>
    /// Consecutive failed reconnects before the client gives up. Null retries forever. A value
    /// below 1 works like 1.
    /// </summary>
    /// <remarks>
    /// Also limits how many more times a subscription tries after the broker refused to start it
    /// again on a reconnect, and how many times it tries on a new channel after its channel
    /// closed. When the broker refuses the last of these attempts too, the subscription stops and
    /// <see cref="Subscription.Completion"/> fails with the broker's error.
    /// The client stays connected and does not call <see cref="OnFailed"/>. With null, such a
    /// subscription tries until it is cancelled or the client stops. If its queue is gone for good,
    /// it logs a warning at each attempt and does not complete.
    /// </remarks>
    public int? MaxRetries { get; init; }

    /// <summary>
    /// First reconnect delay. Doubles per failed attempt, with jitter, up to
    /// <see cref="MaxReconnectDelay"/>.
    /// </summary>
    /// <remarks>
    /// A subscription waits the same delays between its attempts
    /// to start again after its channel closed, or after the broker refused it on a reconnect.
    /// After LavinMQ refused a publish, an RPC request or a queue declare because it is low on disk
    /// space, the client opens the channel that replaces the closed one only this long after the
    /// close.
    /// </remarks>
    public TimeSpan ReconnectDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Longest reconnect delay.</summary>
    public TimeSpan MaxReconnectDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long <see cref="AmqpClient.StopAsync"/> and <see cref="AmqpClient.DisposeAsync"/> wait
    /// for running subscription handlers before they close the connection. Default 30 seconds.
    /// </summary>
    /// <remarks>
    /// After that the connection closes anyway: the handlers still running can't ack, and the
    /// broker delivers their messages again. <see cref="TimeSpan.Zero"/> does not wait, and
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> waits without a limit. Other
    /// negative values are rejected.
    /// </remarks>
    public TimeSpan StopTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Serializers and transforms (compression, encryption). Default: JSON and text.
    /// </summary>
    public MessageCodecs? Codecs { get; init; }

    /// <summary>
    /// Called before every connect and reconnect for the user and password to log in with,
    /// instead of those in the <see cref="ConnectionOptions"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Use it for a password that expires, such as an OAuth 2 access token. When the credentials
    /// have an <see cref="Credentials.ExpiresAt"/>, the client calls it again on the open
    /// connection when 80 % of the time from the call to that expiry has passed, and sends the new
    /// password with <see cref="AmqpConnection.UpdateSecretAsync"/>. This starts when the
    /// connection opens, before the topology is restored and <see cref="OnConnected"/> runs. The
    /// token is cancelled when the client stops, and in a refresh also when the connection closes.
    /// </para>
    /// <para>
    /// An exception from the callback fails <see cref="AmqpClient.StartAsync"/> on the first
    /// connect, and counts as a failed attempt in a reconnect. When it fails in a refresh on the
    /// open connection, or returns credentials that expire in less than 1 second, the client logs
    /// a warning, sends nothing, and tries again after the reconnect delays. If
    /// the broker closes the connection, because the password expired or the broker refused the
    /// new one, the reconnect calls the callback again. A refresh does not change the user.
    /// </para>
    /// </remarks>
    public Func<CancellationToken, ValueTask<Credentials>>? CredentialsProvider { get; init; }

    internal void Validate()
    {
        if (ReconnectDelay < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(ReconnectDelay),
                ReconnectDelay,
                "Must not be negative"
            );
        if (MaxReconnectDelay < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(MaxReconnectDelay),
                MaxReconnectDelay,
                "Must not be negative"
            );
        if (
            StopTimeout != System.Threading.Timeout.InfiniteTimeSpan
            && (StopTimeout < TimeSpan.Zero || StopTimeout.TotalMilliseconds > uint.MaxValue - 1)
        )
            throw new ArgumentOutOfRangeException(
                nameof(StopTimeout),
                StopTimeout,
                "Must not be negative or longer than about 49.7 days"
            );
    }
}

/// <summary>
/// A user and password from <see cref="ClientOptions.CredentialsProvider"/>, for example with an
/// OAuth 2 access token as the password.
/// </summary>
/// <param name="User">
/// User name for PLAIN authentication. With OAuth 2, LavinMQ takes the user name from the token.
/// </param>
/// <param name="Password">The password or access token.</param>
/// <param name="ExpiresAt">
/// When the password expires. The client then sends a new password from the provider on the open
/// connection before that time. Set it only when the broker checks the password with OAuth 2:
/// LavinMQ closes a connection of a local user that sends a new password. Null sends none.
/// </param>
public sealed record Credentials(string User, string Password, DateTimeOffset? ExpiresAt = null)
{
    /// <summary>Returns the credentials as text without the password.</summary>
    /// <returns>The user and the expiry time. The text does not contain the password.</returns>
    public override string ToString() =>
        $"Credentials {{ User = {User}, ExpiresAt = {ExpiresAt} }}";
}

/// <summary>
/// Settings for <see cref="AmqpClient.SubscribeAsync"/> and <see cref="AmqpQueue.ConsumeAsync"/>.
/// </summary>
public sealed record SubscribeOptions
{
    /// <summary>Unacked messages the broker sends ahead. Default 20.</summary>
    public ushort Prefetch { get; init; } = 20;

    /// <summary>Handlers running in parallel. More than 1 loses ordering. Default 1.</summary>
    public int Workers { get; init; } = 1;

    /// <summary>
    /// Acknowledge on delivery. Messages are lost if the handler or the decode fails. Default
    /// false.
    /// </summary>
    public bool NoAck { get; init; }

    /// <summary>
    /// Requeue a message once when its handler throws. Default true.
    /// </summary>
    /// <remarks>
    /// The client requeues the message unless <see cref="Message.Redelivered"/> is set or the
    /// exception is a <see cref="MessageDecodeException"/>, for example from
    /// <see cref="Message.Parse{T}"/> for a body that can't be deserialized. Then it is rejected
    /// without requeue: the broker dead-letters or drops it. The broker sets
    /// <see cref="Message.Redelivered"/> on every message it delivers again, also after a
    /// connection loss or a stopped consumer whose prefetched messages the handler never saw, so
    /// those messages get no second try. False never requeues a message whose handler throws. A
    /// message whose decode fails for a transient reason is requeued after a wait either way (see
    /// <see cref="IMessageTransform.DecodeAsync"/>).
    /// </remarks>
    public bool RequeueOnReject { get; init; } = true;

    /// <summary>Only this consumer may consume from the queue.</summary>
    public bool Exclusive { get; init; }

    /// <summary>Consumer tag. Default: assigned by the broker.</summary>
    public string ConsumerTag { get; init; } = "";

    /// <summary>
    /// Consumer arguments, for example <c>x-priority</c> or <c>x-stream-offset</c>.
    /// </summary>
    /// <remarks>
    /// On a stream, after a reconnect, the subscription starts at the first message it read and has
    /// not settled or has requeued, or after the last settled one, instead of at the
    /// <c>x-stream-offset</c> given here. When the broker tracks the offset, the client leaves the
    /// offset to the broker: with a <see cref="ConsumerTag"/> and no <c>x-stream-offset</c>, or
    /// with <c>x-stream-automatic-offset-tracking</c>.
    /// </remarks>
    public IReadOnlyDictionary<string, object?>? Arguments { get; init; }

    /// <summary>
    /// Called when a handler throws or a message can't be decoded.
    /// </summary>
    /// <remarks>
    /// It is also called for each attempt of a message that is requeued after a transient decode
    /// failure. The client awaits the task before it rejects the message, and the worker takes no
    /// other message meanwhile. Exceptions are also logged.
    /// </remarks>
    public Func<Message, Exception, Task>? OnError { get; init; }

    internal RpcRole RpcRole { get; init; }
}

/// <summary>Settings for declaring a queue with <see cref="AmqpClient.QueueAsync"/>.</summary>
public sealed record QueueOptions
{
    /// <summary>Survives a broker restart. Default true, except for server-named queues.</summary>
    public bool? Durable { get; init; }

    /// <summary>
    /// Only this connection can use it; deleted when it closes. Default false, except for
    /// server-named queues.
    /// </summary>
    public bool? Exclusive { get; init; }

    /// <summary>
    /// Deleted when its last consumer is cancelled. Default false, except for server-named queues.
    /// The client stops restoring the queue and its bindings when its last subscription stops.
    /// </summary>
    public bool? AutoDelete { get; init; }

    /// <summary>
    /// Queue arguments, for example <c>x-queue-type</c>, <c>x-max-length</c> or
    /// <c>x-dead-letter-exchange</c>.
    /// </summary>
    public IReadOnlyDictionary<string, object?>? Arguments { get; init; }
}

/// <summary>
/// Settings for declaring an exchange with <see cref="AmqpClient.ExchangeAsync"/>.
/// </summary>
public sealed record ExchangeOptions
{
    /// <summary>Survives a broker restart. Default true.</summary>
    public bool Durable { get; init; } = true;

    /// <summary>Deleted when its last binding is removed. Default false.</summary>
    public bool AutoDelete { get; init; }

    /// <summary>
    /// Clients can't publish to it directly, only through exchange bindings. Default false.
    /// </summary>
    public bool Internal { get; init; }

    /// <summary>Exchange arguments, for example <c>alternate-exchange</c>.</summary>
    public IReadOnlyDictionary<string, object?>? Arguments { get; init; }
}
