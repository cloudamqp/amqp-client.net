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

    /// <summary>
    /// Publishes to this exchange and waits for the broker's confirm. With <c>mandatory</c>, see
    /// <see cref="AmqpClient.PublishAsync"/>.
    /// </summary>
    public Task PublishAsync<T>(
        T body,
        string routingKey = "",
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) => Client.PublishAsync(body, Name, routingKey, properties, mandatory, cancellationToken);

    /// <summary>
    /// Publishes to this exchange without waiting for a confirm. With <c>mandatory</c>, see
    /// <see cref="AmqpClient.PublishAndForgetAsync"/>.
    /// </summary>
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

    /// <summary>Removes an exchange-to-exchange binding.</summary>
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
    public Task DeleteAsync(bool ifUnused = false, CancellationToken cancellationToken = default) =>
        Client.DeleteExchangeAsync(Name, ifUnused, cancellationToken);

    /// <inheritdoc/>
    public override string ToString() => $"AmqpExchange({Name}, {Type})";
}
