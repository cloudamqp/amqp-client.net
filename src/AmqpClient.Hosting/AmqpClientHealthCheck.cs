using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace CloudAMQP.Amqp;

/// <summary>
/// A health check that reports the connection state of the registered <see cref="AmqpClient"/>.
/// </summary>
/// <remarks>
/// <para>This type is in the <c>CloudAMQP.AmqpClient.Hosting</c> package. It uses the
/// <see cref="AmqpClient"/> that <c>AddAmqpClient</c> registers (see
/// <see cref="Microsoft.Extensions.DependencyInjection.AmqpClientServiceCollectionExtensions"/>).
/// <c>AddAmqpClient</c> does not add the health check. Add it with
/// <c>AddHealthChecks().AddCheck&lt;AmqpClientHealthCheck&gt;("amqp")</c>, as in the
/// example.</para>
/// <para>The check reports healthy while the client is connected, and degraded while it connects
/// or reconnects. It reports the failure status of the registration (unhealthy by default) when
/// the client is not started, is stopped, or gave up after
/// <see cref="ClientOptions.MaxRetries"/>.</para>
/// </remarks>
/// <param name="client">The client to check.</param>
/// <example>
/// <code language="csharp">
/// builder.Services.AddHealthChecks().AddCheck&lt;AmqpClientHealthCheck&gt;("amqp");
/// </code>
/// </example>
public sealed class AmqpClientHealthCheck(AmqpClient client) : IHealthCheck
{
    /// <inheritdoc />
    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        HealthCheckResult result =
            !client.IsStarted ? new(context.Registration.FailureStatus, "Not started or stopped")
            : client.IsConnected ? HealthCheckResult.Healthy("Connected")
            : HealthCheckResult.Degraded("Connecting");
        return Task.FromResult(result);
    }
}
