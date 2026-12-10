using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>A queue declared through <see cref="AmqpClient"/>.</summary>
[SuppressMessage("Naming", "CA1711", Justification = "It is an AMQP queue")]
public sealed class AmqpQueue
{
    private readonly bool _durable;
    private readonly bool _exclusive;
    private readonly IReadOnlyDictionary<string, object?>? _arguments;
    private volatile string _name;

    internal AmqpQueue(AmqpClient client, string name, QueueOptions options)
    {
        Client = client;
        RequestedName = name;
        _name = name;
        bool serverNamed = name.Length == 0;
        // Server-named queues are temporary by default; named queues survive restarts.
        _durable = options.Durable ?? !serverNamed;
        _exclusive = options.Exclusive ?? serverNamed;
        AutoDelete = options.AutoDelete ?? serverNamed;
        _arguments = FieldTable.Copy(options.Arguments);
    }

    /// <summary>The client this queue belongs to.</summary>
    public AmqpClient Client { get; }

    /// <summary>
    /// The queue name. For server-named queues this can change after a reconnect, because the
    /// broker assigns a new name when the queue is declared again.
    /// </summary>
    public string Name => _name;

    internal string RequestedName { get; }

    internal bool AutoDelete { get; }

    internal async Task DeclareAsync(AmqpChannel channel, CancellationToken cancellationToken)
    {
        QueueDeclareResult result = await channel
            .QueueDeclareAsync(
                RequestedName,
                _durable,
                _exclusive,
                AutoDelete,
                arguments: _arguments,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
        _name = result.QueueName;
    }

    /// <summary>
    /// Publishes to this queue through the default exchange and waits for the broker's confirm.
    /// With <c>mandatory</c>, see <see cref="AmqpClient.PublishAsync"/>.
    /// </summary>
    public Task PublishAsync<T>(
        T body,
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) => Client.PublishAsync(body, "", Name, properties, mandatory, cancellationToken);

    /// <summary>
    /// Publishes to this queue without waiting for a confirm. With <c>mandatory</c>, see
    /// <see cref="AmqpClient.PublishAndForgetAsync"/>.
    /// </summary>
    public Task PublishAndForgetAsync<T>(
        T body,
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) => Client.PublishAndForgetAsync(body, "", Name, properties, mandatory, cancellationToken);

    /// <summary>
    /// Consumes with <paramref name="handler"/>. A message is acked when the handler returns and
    /// rejected when it throws. The subscription survives reconnects.
    /// </summary>
    public Task<Subscription> SubscribeAsync(
        Func<Message, Task> handler,
        SubscribeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => Client.SubscribeCoreAsync(this, handler, options, cancellationToken);

    /// <summary>
    /// Consumes as an async stream. Ack each message yourself. Breaking out of the loop cancels the
    /// consumer and returns unacked messages to the queue. The stream ends when the client stops.
    /// It throws the exception that <see cref="Subscription.Completion"/> faults with, for example
    /// <see cref="ConnectionClosedException"/> when the client gives up reconnecting, or
    /// <see cref="ChannelClosedException"/> when the consumer cannot start again after its channel
    /// closed. A message that can't be decoded is not yielded: it is rejected without requeue if
    /// it can never be decoded, and otherwise requeued after a wait, as a subscription does (see
    /// <see cref="IMessageTransform.DecodeAsync"/>). <see cref="Message.Parse{T}"/> runs in your
    /// loop: settle the message when it throws. On a stream, after a reconnect, it continues at
    /// the first message that you have not settled or have requeued, as a subscription does (see
    /// <see cref="SubscribeOptions.Arguments"/>).
    /// </summary>
    /// <param name="options">
    /// <see cref="SubscribeOptions.Prefetch"/>, <see cref="SubscribeOptions.ConsumerTag"/>,
    /// <see cref="SubscribeOptions.Exclusive"/>, <see cref="SubscribeOptions.NoAck"/> and
    /// <see cref="SubscribeOptions.Arguments"/>, for example <c>x-stream-offset</c>, apply as for
    /// <see cref="SubscribeAsync"/>. With <see cref="SubscribeOptions.NoAck"/>,
    /// <see cref="SubscribeOptions.Prefetch"/> does not apply: the broker sends all messages at
    /// once, and the ones that the loop has not read are lost when the loop ends.
    /// <see cref="SubscribeOptions.RequeueOnReject"/> is not used, because you settle each message.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the consumer. The loop then throws <see cref="OperationCanceledException"/>.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <see cref="SubscribeOptions.Workers"/> is not 1 or <see cref="SubscribeOptions.OnError"/> is
    /// set. Both need a handler.
    /// </exception>
    public IAsyncEnumerable<Message> ConsumeAsync(
        SubscribeOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        if (options is { Workers: not 1 })
            throw new ArgumentException("Workers does not apply to ConsumeAsync", nameof(options));
        if (options?.OnError is not null)
            throw new ArgumentException("OnError does not apply to ConsumeAsync", nameof(options));
        return ConsumeCoreAsync(options, cancellationToken);
    }

    private async IAsyncEnumerable<Message> ConsumeCoreAsync(
        SubscribeOptions? options,
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        await using Subscription subscription = await Client
            .SubscribeCoreAsync(this, null, options, cancellationToken)
            .ConfigureAwait(false);
        await foreach (
            Message message in subscription.ReadAllAsync(cancellationToken).ConfigureAwait(false)
        )
            yield return message;
        await subscription.Completion.ConfigureAwait(false);
    }

    /// <summary>Fetches one message, or null if the queue is empty.</summary>
    public Task<Message?> GetAsync(
        bool noAck = false,
        CancellationToken cancellationToken = default
    ) => Client.GetAsync(Name, noAck, cancellationToken);

    /// <summary>Binds this queue to <paramref name="exchange"/>.</summary>
    public async Task<AmqpQueue> BindAsync(
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        await Client
            .BindQueueAsync(this, exchange, bindingKey, arguments, cancellationToken)
            .ConfigureAwait(false);
        return this;
    }

    /// <summary>Binds this queue to <paramref name="exchange"/>.</summary>
    public Task<AmqpQueue> BindAsync(
        AmqpExchange exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindAsync(
            exchange?.Name ?? throw new ArgumentNullException(nameof(exchange)),
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes a binding.</summary>
    public async Task<AmqpQueue> UnbindAsync(
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        await Client
            .UnbindQueueAsync(this, exchange, bindingKey, arguments, cancellationToken)
            .ConfigureAwait(false);
        return this;
    }

    /// <summary>Removes a binding.</summary>
    public Task<AmqpQueue> UnbindAsync(
        AmqpExchange exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        UnbindAsync(
            exchange?.Name ?? throw new ArgumentNullException(nameof(exchange)),
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes all ready messages. Returns how many were removed.</summary>
    public Task<uint> PurgeAsync(CancellationToken cancellationToken = default) =>
        Client.PurgeQueueAsync(Name, cancellationToken);

    /// <summary>
    /// Deletes the queue and stops restoring it. Returns the number of messages it held.
    /// </summary>
    public Task<uint> DeleteAsync(
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default
    ) => Client.DeleteQueueAsync(Name, ifUnused, ifEmpty, cancellationToken);

    /// <inheritdoc/>
    public override string ToString() => $"AmqpQueue({Name})";
}
