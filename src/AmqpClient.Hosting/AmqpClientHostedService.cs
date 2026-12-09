using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;

namespace CloudAMQP.Amqp;

/// <summary>
/// Connects the client when the host starts, and fails the start if the first connect fails.
/// Disposes the client when the host stops.
/// </summary>
internal sealed class AmqpClientHostedService(AmqpClient client) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) =>
        client.StartAsync(cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await client.DisposeAsync().AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
    }
}
