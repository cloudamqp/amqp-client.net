using System;
using System.Linq;
using CloudAMQP.Amqp;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Registers an <see cref="AmqpClient"/> in an <see cref="IServiceCollection"/>.</summary>
/// <remarks>
/// This type is in the <c>CloudAMQP.AmqpClient.Hosting</c> package, in the namespace
/// <c>Microsoft.Extensions.DependencyInjection</c>.
/// </remarks>
public static class AmqpClientServiceCollectionExtensions
{
    /// <summary>
    /// Registers 1 <see cref="AmqpClient"/> singleton for the URL in the connection string
    /// <paramref name="connectionName"/>, and a hosted service that runs it.
    /// </summary>
    /// <remarks>
    /// <para>The hosted service starts the client with the host and disposes it when the host
    /// stops. The client logs to the host's <see cref="ILoggerFactory"/>, unless
    /// <see cref="ClientOptions.Logger"/> is set.</para>
    /// <para>The connection string is read when the client is first resolved. A missing one fails
    /// the host start with <see cref="InvalidOperationException"/>.</para>
    /// </remarks>
    /// <example>
    /// <code language="csharp">
    /// HostApplicationBuilder builder = Host.CreateApplicationBuilder(args);
    /// builder.Services.AddAmqpClient(); // the URL in ConnectionStrings:Amqp
    /// builder.Services.AddHostedService&lt;OrderWorker&gt;();
    /// builder.Build().Run();
    /// </code>
    /// </example>
    /// <param name="services">The service collection to add the client to.</param>
    /// <param name="connectionName">
    /// Name of the connection string with the AMQP URL. Default <c>Amqp</c>, which reads
    /// <c>ConnectionStrings:Amqp</c>.
    /// </param>
    /// <param name="options">Client options. Default: <see cref="ClientOptions"/> defaults.</param>
    /// <returns><paramref name="services"/>, to chain calls.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="connectionName"/> is null or empty.
    /// </exception>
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
    /// a hosted service that runs it.
    /// </summary>
    /// <remarks>
    /// The hosted service starts the client with the host and disposes it when the host stops.
    /// The client logs to the host's <see cref="ILoggerFactory"/>, unless
    /// <see cref="ClientOptions.Logger"/> is set.
    /// </remarks>
    /// <param name="services">The service collection to add the client to.</param>
    /// <param name="connectionOptions">
    /// The broker to connect to, for example from <see cref="ConnectionOptions.Parse"/>.
    /// </param>
    /// <param name="options">Client options. Default: <see cref="ClientOptions"/> defaults.</param>
    /// <returns><paramref name="services"/>, to chain calls.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connectionOptions"/> is null.
    /// </exception>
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
    /// singleton, and a hosted service that runs it.
    /// </summary>
    /// <remarks>
    /// The hosted service starts the client with the host and disposes it when the host stops.
    /// The factory sets the logger itself.
    /// </remarks>
    /// <param name="services">The service collection to add the client to.</param>
    /// <param name="factory">Creates the client from the service provider.</param>
    /// <returns><paramref name="services"/>, to chain calls.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="services"/> or <paramref name="factory"/> is null.
    /// </exception>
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
