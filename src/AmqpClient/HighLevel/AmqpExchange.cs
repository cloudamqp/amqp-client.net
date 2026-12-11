using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>An exchange declared through <see cref="AmqpClient"/>.</summary>
public sealed class AmqpExchange
{
    private readonly ExchangeOptions _options;

    internal AmqpExchange(AmqpClient client, string name, string type, ExchangeOptions options)
    {
        Client = client;
        Name = name;
        Type = type;
        _options = options with { Arguments = FieldTable.Copy(options.Arguments) };
    }

    /// <summary>The client this exchange belongs to.</summary>
    public AmqpClient Client { get; }

    /// <summary>Exchange name. Empty for the default exchange.</summary>
    public string Name { get; }

    /// <summary>Exchange type: direct, fanout, topic, headers, or a plugin type.</summary>
    public string Type { get; }

    /// <summary>
    /// True for exchanges the broker always has (the default exchange and <c>amq.*</c>).
    /// </summary>
    internal bool IsBuiltIn =>
        Name.Length == 0 || Name.StartsWith("amq.", StringComparison.Ordinal);

    internal Task DeclareAsync(AmqpChannel channel, CancellationToken cancellationToken) =>
        IsBuiltIn
            ? Task.CompletedTask
            : channel.ExchangeDeclareAsync(
                Name,
                Type,
                _options.Durable,
                _options.AutoDelete,
                _options.Internal,
                arguments: _options.Arguments,
                cancellationToken: cancellationToken
            );

    /// <summary>Publishes to this exchange and waits for the broker's confirm.</summary>
    /// <remarks>
    /// Works like <see cref="AmqpClient.PublishAsync"/>, and throws the same exceptions.
    /// </remarks>
    /// <typeparam name="T">The type of the body.</typeparam>
    /// <param name="body">
    /// The message body. A <see cref="string"/> is sent as UTF-8. A <c>byte[]</c> or memory is sent
    /// as it is. The client serializes other objects by content type, JSON by default.
    /// </param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="properties">The message properties and headers. Null uses the defaults.</param>
    /// <param name="mandatory">
    /// True makes the broker return a message that it cannot route to a queue.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker confirms the message.</returns>
    /// <example>
    /// <code language="csharp">
    /// AmqpExchange events = await client.TopicExchangeAsync("events");
    /// AmqpQueue audit = await client.QueueAsync("audit");
    /// await audit.BindAsync(events, "order.*");
    ///
    /// await events.PublishAsync("order created", "order.created");
    /// </code>
    /// </example>
    public Task PublishAsync<T>(
        T body,
        string routingKey = "",
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) => Client.PublishAsync(body, Name, routingKey, properties, mandatory, cancellationToken);

    /// <summary>Publishes to this exchange without waiting for a confirm.</summary>
    /// <remarks>
    /// Works like <see cref="AmqpClient.PublishAndForgetAsync"/>, and throws the same exceptions.
    /// </remarks>
    /// <typeparam name="T">The type of the body.</typeparam>
    /// <param name="body">
    /// The message body. A <see cref="string"/> is sent as UTF-8. A <c>byte[]</c> or memory is sent
    /// as it is. The client serializes other objects by content type, JSON by default.
    /// </param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="properties">The message properties and headers. Null uses the defaults.</param>
    /// <param name="mandatory">
    /// True makes the broker return a message that it cannot route to a queue.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the message is buffered for sending.</returns>
    public Task PublishAndForgetAsync<T>(
        T body,
        string routingKey = "",
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) =>
        Client.PublishAndForgetAsync(
            body,
            Name,
            routingKey,
            properties,
            mandatory,
            cancellationToken
        );

    /// <summary>Binds this exchange (the destination) to <paramref name="source"/>.</summary>
    /// <remarks>The client makes the binding again after a reconnect.</remarks>
    /// <param name="source">The name of the exchange that routes the messages.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>This exchange, after the broker has made the binding.</returns>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="source"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    public async Task<AmqpExchange> BindAsync(
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        await Client
            .BindExchangeAsync(Name, source, bindingKey, arguments, cancellationToken)
            .ConfigureAwait(false);
        return this;
    }

    /// <summary>Binds this exchange (the destination) to <paramref name="source"/>.</summary>
    /// <remarks>The client makes the binding again after a reconnect.</remarks>
    /// <param name="source">The exchange that routes the messages.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>This exchange, after the broker has made the binding.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is null.</exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public Task<AmqpExchange> BindAsync(
        AmqpExchange source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindAsync(
            source?.Name ?? throw new ArgumentNullException(nameof(source)),
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes the binding of this exchange to <paramref name="source"/>.</summary>
    /// <param name="source">The name of the exchange that routes the messages.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>This exchange, after the broker has removed the binding.</returns>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="source"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    public async Task<AmqpExchange> UnbindAsync(
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        await Client
            .UnbindExchangeAsync(Name, source, bindingKey, arguments, cancellationToken)
            .ConfigureAwait(false);
        return this;
    }

    /// <summary>Deletes the exchange and stops restoring it.</summary>
    /// <param name="ifUnused">
    /// True deletes the exchange only if it has no bindings. Otherwise the broker refuses with 406
    /// (PRECONDITION_FAILED).
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has deleted the exchange.</returns>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public Task DeleteAsync(bool ifUnused = false, CancellationToken cancellationToken = default) =>
        Client.DeleteExchangeAsync(Name, ifUnused, cancellationToken);

    /// <inheritdoc/>
    public override string ToString() => $"AmqpExchange({Name}, {Type})";
}
