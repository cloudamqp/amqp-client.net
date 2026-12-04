using System;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>
/// RPC calls over direct reply-to (<c>amq.rabbitmq.reply-to</c>): one channel per connection,
/// replies matched to calls by correlation ID.
/// </summary>
internal sealed class RpcClient
{
    private const string ReplyTo = "amq.rabbitmq.reply-to";
    private readonly ConcurrentDictionary<string, TaskCompletionSource<Message>> _pending = new(
        StringComparer.Ordinal
    );

    private RpcClient(AmqpChannel channel) => Channel = channel;

    public AmqpChannel Channel { get; }

    public static async Task<RpcClient> CreateAsync(
        AmqpConnection connection,
        CancellationToken cancellationToken
    )
    {
        AmqpChannel channel = await connection
            .OpenChannelAsync(cancellationToken)
            .ConfigureAwait(false);
        AmqpConsumer consumer = await channel
            .BasicConsumeAsync(ReplyTo, noAck: true, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        var client = new RpcClient(channel);
        _ = client.ReceiveAsync(consumer);
        return client;
    }

    private async Task ReceiveAsync(AmqpConsumer consumer)
    {
        Exception error;
        try
        {
            await foreach (Message reply in consumer.ReadAllAsync().ConfigureAwait(false))
            {
                // Replies to calls that timed out have no entry and are dropped.
                if (
                    reply.Properties.CorrelationId is { } id
                    && _pending.TryRemove(id, out var call)
                )
                    call.TrySetResult(reply);
            }
            error = new ChannelClosedException("RPC reply consumer ended");
        }
        catch (AmqpException e)
        {
            error = e;
        }
        foreach (string id in _pending.Keys)
            if (_pending.TryRemove(id, out var call))
                call.TrySetException(error);
    }

    public async Task<Message> CallAsync(
        string queue,
        ReadOnlyMemory<byte> body,
        Properties properties,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        string id = RandomNumberGenerator.GetHexString(32, lowercase: true);
        var call = new TaskCompletionSource<Message>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _pending[id] = call;
        try
        {
            properties.CorrelationId = id;
            properties.ReplyTo = ReplyTo;
            await Channel
                .BasicPublishAsync(body, "", queue, properties, false, cancellationToken)
                .ConfigureAwait(false);
            return await call.Task.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _pending.TryRemove(id, out _);
        }
    }
}

public sealed partial class AmqpClient
{
    private readonly SemaphoreSlim _rpcLock = new(1, 1);

    /// <summary>
    /// Sends <paramref name="request"/> to the queue <paramref name="queue"/> and waits for the
    /// reply. Read the reply with <see cref="Message.Parse{T}"/>.
    /// </summary>
    /// <exception cref="TimeoutException">No reply within <paramref name="timeout"/> (default 30
    /// seconds).</exception>
    /// <exception cref="MessageDecodeException">The reply could not be decoded.</exception>
    public async Task<Message> RpcCallAsync<T>(
        string queue,
        T request,
        TimeSpan? timeout = null,
        Properties? properties = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(queue);
        (ReadOnlyMemory<byte> body, Properties props) = await EncodeAsync(
                request,
                "",
                queue,
                properties,
                cancellationToken
            )
            .ConfigureAwait(false);
        props.DeliveryMode = properties?.DeliveryMode ?? 1;
        RpcClient rpc = await RpcClientAsync(cancellationToken).ConfigureAwait(false);
        Message reply = await rpc.CallAsync(
                queue,
                body,
                props,
                timeout ?? TimeSpan.FromSeconds(30),
                cancellationToken
            )
            .ConfigureAwait(false);
        await Codecs.DecodeAsync(reply, cancellationToken).ConfigureAwait(false);
        return reply;
    }

    /// <summary>
    /// Serves RPC requests on <paramref name="queue"/>, which is declared first. The handler's
    /// return value is sent to the caller. Its content type is chosen as for a published message,
    /// not copied from the request. If the handler throws, the request is rejected without requeue
    /// and the caller times out: <see cref="SubscribeOptions.RequeueOnReject"/> is not used.
    /// </summary>
    public async Task<Subscription> RpcServerAsync<TRequest, TResponse>(
        string queue,
        Func<TRequest?, Task<TResponse>> handler,
        SubscribeOptions? options = null,
        QueueOptions? queueOptions = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        AmqpQueue q = await QueueAsync(queue, queueOptions, cancellationToken)
            .ConfigureAwait(false);
        options = (options ?? new SubscribeOptions()) with { RequeueOnReject = false };
        return await SubscribeCoreAsync(
                q,
                async message =>
                {
                    TResponse response = await handler(message.Parse<TRequest>())
                        .ConfigureAwait(false);
                    if (message.Properties.ReplyTo is not { Length: > 0 } replyTo)
                        return;
                    var props = new Properties
                    {
                        CorrelationId = message.Properties.CorrelationId,
                        DeliveryMode = 1,
                    };
                    // Transforms and key providers get this token, not the client's own
                    using var publish = CancellationTokenSource.CreateLinkedTokenSource(
                        StoppingToken
                    );
                    await PublishAndForgetAsync(response, "", replyTo, props, publish.Token)
                        .ConfigureAwait(false);
                },
                options,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<RpcClient> RpcClientAsync(CancellationToken cancellationToken)
    {
        Session session = await SessionAsync(cancellationToken).ConfigureAwait(false);
        if (session.Rpc is { Channel.IsClosed: false } rpc)
            return rpc;
        await _rpcLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (session.Rpc is { Channel.IsClosed: false } existing)
                return existing;
            session.Rpc = await RpcClient
                .CreateAsync(session.Connection, cancellationToken)
                .ConfigureAwait(false);
            return session.Rpc;
        }
        finally
        {
            _rpcLock.Release();
        }
    }
}
