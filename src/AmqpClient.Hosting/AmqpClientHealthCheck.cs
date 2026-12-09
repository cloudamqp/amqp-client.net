using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace CloudAMQP.Amqp;

/// <summary>
/// Reports the connection of the registered <see cref="AmqpClient"/>: healthy while connected,
/// degraded while it connects or reconnects, and the registration's failure status (unhealthy by
/// default) when it is not started, stopped, or gave up after
/// <see cref="ClientOptions.MaxRetries"/>.
/// </summary>
/// <example>
/// <code>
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
