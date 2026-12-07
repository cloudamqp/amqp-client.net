using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

public sealed partial class AmqpClient
{
    // ---- Declarations ----

    /// <summary>
    /// Declares a queue and returns it. Named queues are durable by default. An empty name declares
    /// a server-named, exclusive, auto-delete queue. Declaring the same name again returns the same
    /// object.
    /// </summary>
    public async Task<AmqpQueue> QueueAsync(
        string name = "",
        QueueOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(name);
        if (Topology.FindQueue(name) is { } existing)
            return existing;
        var queue = new AmqpQueue(this, name, options ?? new QueueOptions());
        await WithOpsChannelAsync(
                async ch =>
                {
                    await queue.DeclareAsync(ch, cancellationToken).ConfigureAwait(false);
                    queue = Topology.AddOrGet(queue);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return queue;
    }

    /// <summary>Declares an exchange of any type and returns it. Durable by default.</summary>
    public async Task<AmqpExchange> ExchangeAsync(
        string name,
        string type,
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentException.ThrowIfNullOrEmpty(type);
        if (Topology.FindExchange(name) is { } existing)
            return existing;
        var exchange = new AmqpExchange(this, name, type, options ?? new ExchangeOptions());
        await WithOpsChannelAsync(
                async ch =>
                {
                    await exchange.DeclareAsync(ch, cancellationToken).ConfigureAwait(false);
                    if (!exchange.IsBuiltIn)
                        Topology.Add(exchange);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return exchange;
    }

    /// <summary>Declares a direct exchange. Default: the built-in <c>amq.direct</c>.</summary>
    public Task<AmqpExchange> DirectExchangeAsync(
        string name = "amq.direct",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "direct", options, cancellationToken);

    /// <summary>Declares a fanout exchange. Default: the built-in <c>amq.fanout</c>.</summary>
    public Task<AmqpExchange> FanoutExchangeAsync(
        string name = "amq.fanout",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "fanout", options, cancellationToken);

    /// <summary>Declares a topic exchange. Default: the built-in <c>amq.topic</c>.</summary>
    public Task<AmqpExchange> TopicExchangeAsync(
        string name = "amq.topic",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "topic", options, cancellationToken);

    /// <summary>Declares a headers exchange. Default: the built-in <c>amq.headers</c>.</summary>
    public Task<AmqpExchange> HeadersExchangeAsync(
        string name = "amq.headers",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "headers", options, cancellationToken);

    /// <summary>The default exchange, which routes to the queue named by the routing key.</summary>
    public AmqpExchange DefaultExchange => new(this, "", "direct", new ExchangeOptions());

    // ---- Publishing ----

    /// <summary>
    /// Publishes a message and waits for the broker to confirm it. Messages are persistent unless
    /// <see cref="Properties.DeliveryMode"/> says otherwise. Strings, byte arrays and memory are
    /// sent as is; other objects are serialized by content type (default JSON). Many concurrent
    /// calls are fine and are much faster than one at a time.
    /// </summary>
    /// <exception cref="PublishNackedException">The broker refused the message.</exception>
    public async Task PublishAsync<T>(
        T body,
        string exchange,
        string routingKey = "",
        Properties? properties = null,
        CancellationToken cancellationToken = default
    )
    {
        (ReadOnlyMemory<byte> bytes, Properties props) = await EncodeAsync(
                body,
                exchange,
                routingKey,
                properties,
                cancellationToken
            )
            .ConfigureAwait(false);
        AmqpChannel channel = await PublishChannelAsync(cancellationToken).ConfigureAwait(false);
        await channel
            .BasicPublishConfirmAsync(bytes, exchange, routingKey, props, false, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Publishes a message without waiting for a confirm. Returns when the message is buffered for
    /// sending. Call <see cref="WaitForConfirmsAsync"/> to wait for every publish so far.
    /// </summary>
    public async Task PublishAndForgetAsync<T>(
        T body,
        string exchange,
        string routingKey = "",
        Properties? properties = null,
        CancellationToken cancellationToken = default
    )
    {
        (ReadOnlyMemory<byte> bytes, Properties props) = await EncodeAsync(
                body,
                exchange,
                routingKey,
                properties,
                cancellationToken
            )
            .ConfigureAwait(false);
        AmqpChannel channel = await PublishChannelAsync(cancellationToken).ConfigureAwait(false);
        AmqpChannel? previous = Interlocked.Exchange(ref _forgetChannel, channel);
        if (previous != channel)
            KeepLostError(previous);
        await channel
            .BasicPublishAsync(bytes, exchange, routingKey, props, false, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Waits until every message published so far is confirmed. False if the broker nacked any.
    /// </summary>
    /// <remarks>
    /// A nack is reported by every call that covers it, until one of them has returned false. A
    /// canceled call does not count, so the next call reports the nack.
    /// </remarks>
    /// <exception cref="ChannelClosedException">
    /// The publish channel closed before the broker confirmed every message, or before a call
    /// reported a nack. The exception comes once. The next call waits on the new channel.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The connection closed before the broker confirmed every message, or before a call reported
    /// a nack.
    /// </exception>
    public async Task<bool> WaitForConfirmsAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _forgetChannel) is { IsClosed: true } forget)
        {
            Interlocked.CompareExchange(ref _forgetChannel, null, forget);
            KeepLostError(forget);
        }
        if (Interlocked.Exchange(ref _forgetLost, null) is { } lost)
            throw lost;
        AmqpChannel channel = await PublishChannelAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await channel.WaitForConfirmsAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (AmqpException) when (channel.IsClosed)
        {
            // This call reports the loss, so the next call must not report it again
            Interlocked.CompareExchange(ref _forgetChannel, null, channel);
            throw;
        }
    }

    private void KeepLostError(AmqpChannel? channel)
    {
        if (channel?.LostConfirmsError is { } error)
            Interlocked.CompareExchange(ref _forgetLost, error, null);
    }

    // The channel the last PublishAndForgetAsync used, and an unreported loss on an older one
    private AmqpChannel? _forgetChannel;
    private Exception? _forgetLost;

    private async ValueTask<(ReadOnlyMemory<byte>, Properties)> EncodeAsync<T>(
        T body,
        string exchange,
        string routingKey,
        Properties? properties,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        // Copy, because serializers and transforms set properties and the caller may reuse theirs.
        Properties props = properties is null ? new Properties() : properties with { };
        props.DeliveryMode ??= 2;
        ReadOnlyMemory<byte> bytes = Codecs.Serialize(body, props);
        if (Codecs.Transforms.Count > 0)
            bytes = await Codecs
                .EncodeAsync(
                    bytes,
                    new MessageContext(props, exchange, routingKey),
                    cancellationToken
                )
                .ConfigureAwait(false);
        return (bytes, props);
    }

    // ---- Consuming ----

    /// <summary>
    /// Consumes from <paramref name="queue"/> with <paramref name="handler"/>. Messages are
    /// decrypted and decompressed before the handler runs. A message is acked when the handler
    /// returns, and rejected when it throws: requeued on a first delivery, dead-lettered or dropped
    /// if <see cref="Message.Redelivered"/> is set (see
    /// <see cref="SubscribeOptions.RequeueOnReject"/>). Messages that can't be decoded are rejected
    /// without requeue.
    /// </summary>
    public Task<Subscription> SubscribeAsync(
        string queue,
        Func<Message, Task> handler,
        SubscribeOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        AmqpQueue q = Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions());
        return SubscribeCoreAsync(q, handler, options, cancellationToken);
    }

    internal async Task<Subscription> SubscribeCoreAsync(
        AmqpQueue queue,
        Func<Message, Task>? handler,
        SubscribeOptions? options,
        CancellationToken cancellationToken
    )
    {
        options ??= new SubscribeOptions();
        if (options.Workers < 1)
            throw new ArgumentOutOfRangeException(nameof(options), "Workers must be at least 1");
        var subscription = new Subscription(this, queue, handler, options);
        Topology.Starting(queue);
        try
        {
            Session session = await SessionAsync(cancellationToken).ConfigureAwait(false);
            await subscription
                .ResumeAsync(session.Connection, declare: false, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            Topology.NotStarted(queue);
            throw;
        }
        Topology.Add(subscription);
        // A stop takes its list of subscriptions after it sets these, so one side sees the other
        bool stopped;
        lock (_lock)
            stopped = _stop is not null || _stopping.IsCancellationRequested;
        if (stopped)
        {
            subscription.Stop(null);
            throw new ConnectionClosedException("The client is stopped");
        }
        subscription.StartWorkers();
        return subscription;
    }

    internal void Unregister(Subscription subscription) => Topology.Remove(subscription);

    /// <summary>
    /// Fetches one message from <paramref name="queue"/>, or null if it is empty.
    /// </summary>
    /// <remarks>Ack the message before the connection closes, or the broker requeues it.</remarks>
    public async Task<Message?> GetAsync(
        string queue,
        bool noAck = false,
        CancellationToken cancellationToken = default
    )
    {
        Message? message = null;
        await WithOpsChannelAsync(
                async ch =>
                    message = await ch.BasicGetAsync(queue, noAck, cancellationToken)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (message is null)
            return null;
        try
        {
            await Codecs.DecodeAsync(message, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is MessageDecodeException or OperationCanceledException)
        {
            // Retrying a decode won't help, so drop or dead-letter it, like a subscription does.
            // A cancelled get puts the message back.
            await message
                .RejectAsync(requeue: e is OperationCanceledException, CancellationToken.None)
                .ConfigureAwait(false);
            throw;
        }
        return message;
    }

    // ---- Bindings and deletes ----

    internal async Task BindQueueAsync(
        AmqpQueue queue,
        string exchange,
        string key,
        IReadOnlyDictionary<string, object?>? arguments,
        CancellationToken cancellationToken
    )
    {
        var binding = new Topology.Binding(false, queue, queue.Name, exchange, key, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await Topology.BindAsync(ch, binding, cancellationToken).ConfigureAwait(false);
                    Topology.Add(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async Task UnbindQueueAsync(
        AmqpQueue queue,
        string exchange,
        string key,
        IReadOnlyDictionary<string, object?>? arguments,
        CancellationToken cancellationToken
    )
    {
        var binding = new Topology.Binding(false, queue, queue.Name, exchange, key, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.QueueUnbindAsync(
                            queue.Name,
                            exchange,
                            key,
                            binding.Arguments,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    Topology.Remove(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Binds queue <paramref name="queue"/> to <paramref name="exchange"/>. Restored after
    /// reconnects.
    /// </summary>
    public Task BindAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindQueueAsync(
            Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions()),
            exchange,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes a queue binding.</summary>
    public Task UnbindAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        UnbindQueueAsync(
            Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions()),
            exchange,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>
    /// Binds exchange <paramref name="destination"/> to <paramref name="source"/>. Restored after
    /// reconnects.
    /// </summary>
    public async Task BindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        var binding = new Topology.Binding(true, null, destination, source, bindingKey, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await Topology.BindAsync(ch, binding, cancellationToken).ConfigureAwait(false);
                    Topology.Add(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Removes an exchange-to-exchange binding.</summary>
    public async Task UnbindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        var binding = new Topology.Binding(true, null, destination, source, bindingKey, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.ExchangeUnbindAsync(
                            destination,
                            source,
                            bindingKey,
                            binding.Arguments,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    Topology.Remove(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Removes all ready messages from a queue. Returns how many were removed.</summary>
    public async Task<uint> PurgeQueueAsync(
        string queue,
        CancellationToken cancellationToken = default
    )
    {
        uint count = 0;
        await WithOpsChannelAsync(
                async ch =>
                    count = await ch.QueuePurgeAsync(queue, cancellationToken)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        return count;
    }

    /// <summary>
    /// Deletes a queue and stops restoring it. Returns the number of messages it held.
    /// </summary>
    public async Task<uint> DeleteQueueAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default
    )
    {
        uint count = 0;
        await WithOpsChannelAsync(
                async ch =>
                {
                    count = await ch.QueueDeleteAsync(queue, ifUnused, ifEmpty, cancellationToken)
                        .ConfigureAwait(false);
                    Topology.RemoveQueue(queue);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return count;
    }

    /// <summary>Deletes an exchange and stops restoring it.</summary>
    public async Task DeleteExchangeAsync(
        string exchange,
        bool ifUnused = false,
        CancellationToken cancellationToken = default
    )
    {
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.ExchangeDeleteAsync(exchange, ifUnused, cancellationToken)
                        .ConfigureAwait(false);
                    Topology.RemoveExchange(exchange);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private readonly SemaphoreSlim _opsLock = new(1, 1);

    /// <summary>
    /// Runs one call at a time on the ops channel. Callers wait here and not on the channel, so a
    /// call that makes the broker close the channel fails alone and the next call gets a new one.
    /// A call that changes the record of the topology does that in <paramref name="action"/>,
    /// after the broker's answer, so the broker and the record change under one lock.
    /// </summary>
    private async Task WithOpsChannelAsync(
        Func<AmqpChannel, Task> action,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            // Taken before the lock: a caller that holds the lock must not wait for a reconnect
            AmqpChannel channel = await OpsChannelAsync(cancellationToken).ConfigureAwait(false);
            await _opsLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (channel.IsClosed)
                    continue;
                await action(channel).ConfigureAwait(false);
                return;
            }
            finally
            {
                _opsLock.Release();
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="action"/> under the lock of <see cref="WithOpsChannelAsync"/>, for a
    /// declare on another channel that must not cross a client call. The action must not wait for
    /// a reconnect: a call in <see cref="ClientOptions.OnConnected"/> waits for this lock, and the
    /// reconnect waits for that callback.
    /// </summary>
    internal async Task WithOpsLockAsync(Func<Task> action, CancellationToken cancellationToken)
    {
        await _opsLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await action().ConfigureAwait(false);
        }
        finally
        {
            _opsLock.Release();
        }
    }
}
