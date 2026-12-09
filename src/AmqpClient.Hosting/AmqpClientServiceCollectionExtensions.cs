using System;
using System.Linq;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace CloudAMQP.Amqp;

/// <summary>Registers an <see cref="AmqpClient"/> in an <see cref="IServiceCollection"/>.</summary>
public static class AmqpClientServiceCollectionExtensions
{
    /// <summary>
    /// Registers 1 <see cref="AmqpClient"/> singleton for the URL in the connection string
    /// <paramref name="connectionName"/> (<c>ConnectionStrings:Amqp</c> by default), and a hosted
    /// service that starts the client with the host and disposes it when the host stops.
    /// </summary>
    /// <remarks>
    /// The client logs to the host's <see cref="ILoggerFactory"/>, unless
    /// <see cref="ClientOptions.Logger"/> is set. The connection string is read when the client is
    /// first resolved: a missing one fails the host start with
    /// <see cref="InvalidOperationException"/>.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// An <see cref="AmqpClient"/> is already registered.
    /// </exception>
    public static IServiceCollection AddAmqpClient(
        this IServiceCollection services,
        string connectionName = "Amqp",
        ClientOptions? options = null
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionName);
        return services.AddAmqpClient(sp =>
        {
            string? url = sp.GetRequiredService<IConfiguration>()
                .GetConnectionString(connectionName);
            if (string.IsNullOrWhiteSpace(url))
                throw new InvalidOperationException(
                    $"No connection string '{connectionName}' for AmqpClient: set "
                        + $"ConnectionStrings:{connectionName} to an amqp:// or amqps:// URL"
                );
            return new AmqpClient(url, WithHostLogger(sp, options));
        });
    }

    /// <summary>
    /// Registers 1 <see cref="AmqpClient"/> singleton for <paramref name="connectionOptions"/>, and
    /// a hosted service that starts the client with the host and disposes it when the host stops.
    /// </summary>
    /// <remarks>
    /// The client logs to the host's <see cref="ILoggerFactory"/>, unless
    /// <see cref="ClientOptions.Logger"/> is set.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// An <see cref="AmqpClient"/> is already registered.
    /// </exception>
    public static IServiceCollection AddAmqpClient(
        this IServiceCollection services,
        ConnectionOptions connectionOptions,
        ClientOptions? options = null
    )
    {
        ArgumentNullException.ThrowIfNull(connectionOptions);
        return services.AddAmqpClient(sp => new AmqpClient(
            connectionOptions,
            WithHostLogger(sp, options)
        ));
    }

    /// <summary>
    /// Registers the <see cref="AmqpClient"/> that <paramref name="factory"/> creates as a
    /// singleton, and a hosted service that starts the client with the host and disposes it when
    /// the host stops. The factory sets the logger itself.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// An <see cref="AmqpClient"/> is already registered.
    /// </exception>
    public static IServiceCollection AddAmqpClient(
        this IServiceCollection services,
        Func<IServiceProvider, AmqpClient> factory
    )
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(factory);
        if (services.Any(d => d.ServiceType == typeof(AmqpClient)))
            throw new InvalidOperationException("An AmqpClient is already registered");
        services.AddSingleton(factory);
        services.AddHostedService(sp => new AmqpClientHostedService(
            sp.GetRequiredService<AmqpClient>()
        ));
        return services;
    }

    private static ClientOptions WithHostLogger(IServiceProvider services, ClientOptions? options)
    {
        options ??= new ClientOptions();
        return options.Logger is null
            ? options with
            {
                Logger = services.GetService<ILoggerFactory>()?.CreateLogger<AmqpClient>(),
            }
            : options;
    }
}
