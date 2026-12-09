using System.Collections.Concurrent;
using CloudAMQP.Amqp.Tests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class HostingTests
{
    private static HostApplicationBuilder Builder(string? url)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        if (url is not null)
            builder.Configuration.AddInMemoryCollection([new("ConnectionStrings:Amqp", url)]);
        return builder;
    }

    [Fact]
    public async Task AddAmqpClient_registers_1_singleton_that_the_host_start_connects_to_the_url()
    {
        await using var proxy = new TcpProxy();
        var builder = Builder(proxy.Uri());
        builder.Services.AddAmqpClient();
        using IHost host = builder.Build();

        var registration = Assert.Single(builder.Services, d =>
            d.ServiceType == typeof(AmqpClient)
        );
        Assert.Equal(ServiceLifetime.Singleton, registration.Lifetime);
        var client = host.Services.GetRequiredService<AmqpClient>();
        Assert.Same(client, host.Services.GetRequiredService<AmqpClient>());
        Assert.False(client.IsStarted);

        await Wait.For(host.StartAsync(Wait.Ct));

        Assert.True(client.IsConnected);
        Assert.Equal(1, proxy.Accepted);
        await Wait.For(host.StopAsync(Wait.Ct));
    }

    [Fact]
    public void A_second_AddAmqpClient_throws()
    {
        var services = new ServiceCollection();
        services.AddAmqpClient(ConnectionOptions.Parse(Broker.Uri));

        Assert.Throws<InvalidOperationException>(() => services.AddAmqpClient());
    }

    [Fact]
    public async Task A_missing_connection_string_fails_the_host_start_with_its_name()
    {
        var builder = Builder(null);
        builder.Services.AddAmqpClient("Orders");
        using IHost host = builder.Build();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.StartAsync(Wait.Ct)
        );
        Assert.Contains("ConnectionStrings:Orders", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_host_start_fails_when_the_first_connect_fails()
    {
        await using var proxy = new TcpProxy { Down = true };
        var builder = Builder(proxy.Uri());
        builder.Services.AddAmqpClient();
        using IHost host = builder.Build();

        await Assert.ThrowsAnyAsync<Exception>(() =>
            host.StartAsync(Wait.Ct).WaitAsync(Wait.Timeout, Wait.Ct)
        );
        Assert.False(host.Services.GetRequiredService<AmqpClient>().IsStarted);
    }

    [Fact]
    public async Task The_host_stop_lets_a_running_handler_ack_and_requeues_the_prefetched_message()
    {
        await using var names = new Names();
        var builder = Builder(Broker.Uri);
        builder.Services.AddAmqpClient();
        using IHost host = builder.Build();
        await Wait.For(host.StartAsync(Wait.Ct));
        var client = host.Services.GetRequiredService<AmqpClient>();
        var queue = await client.QueueAsync(
            names.Queue("hosting-stop"),
            cancellationToken: Wait.Ct
        );
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            new SubscribeOptions { Prefetch = 2 },
            Wait.Ct
        );
        await queue.PublishAsync("first", cancellationToken: Wait.Ct);
        await queue.PublishAsync("second", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 2,
            "both messages to be delivered"
        );

        Task stop = host.StopAsync(Wait.Ct);
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        release.SetResult();
        await Wait.For(stop);

        Assert.True(subscription.Completion.IsCompletedSuccessfully);
        Assert.False(client.IsStarted);
        Assert.False(client.IsConnected);
        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to requeue the prefetched message"
        );
        var again = await check.GetAsync(queue.Name, noAck: true, Wait.Ct);
        Assert.Equal("second", again!.BodyString);
        Assert.True(again.Redelivered);
        Assert.Null(await check.GetAsync(queue.Name, noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task The_client_logs_to_the_host_logger_factory()
    {
        var provider = new ConnectedLoggerProvider();
        var builder = Builder(Broker.Uri);
        builder.Logging.AddProvider(provider);
        builder.Services.AddAmqpClient();
        using IHost host = builder.Build();

        await Wait.For(host.StartAsync(Wait.Ct));
        await Wait.For(host.StopAsync(Wait.Ct));

        Assert.Equal(["CloudAMQP.Amqp.AmqpClient"], provider.Categories);
    }

    [Fact]
    public async Task A_logger_in_the_options_replaces_the_host_logger()
    {
        var provider = new ConnectedLoggerProvider();
        int connected = 0;
        var builder = Builder(Broker.Uri);
        builder.Logging.AddProvider(provider);
        builder.Services.AddAmqpClient(
            options: new ClientOptions { Logger = new LogHook("Connected", () => connected++) }
        );
        using IHost host = builder.Build();

        await Wait.For(host.StartAsync(Wait.Ct));
        await Wait.For(host.StopAsync(Wait.Ct));

        Assert.Equal(1, connected);
        Assert.Empty(provider.Categories);
    }

    [Fact]
    public async Task The_health_check_reports_the_connection_state()
    {
        await using var proxy = new TcpProxy();
        var builder = Builder(proxy.Uri());
        builder.Services.AddAmqpClient(options: Clients.Fast());
        using IHost host = builder.Build();
        var check = new AmqpClientHealthCheck(host.Services.GetRequiredService<AmqpClient>());
        var context = new HealthCheckContext
        {
            Registration = new HealthCheckRegistration("amqp", check, HealthStatus.Unhealthy, null),
        };
        async Task<HealthStatus> StatusAsync() =>
            (await check.CheckHealthAsync(context, Wait.Ct)).Status;

        Assert.Equal(HealthStatus.Unhealthy, await StatusAsync());
        await Wait.For(host.StartAsync(Wait.Ct));
        Assert.Equal(HealthStatus.Healthy, await StatusAsync());

        proxy.Down = true;
        proxy.Cut();
        await Wait.UntilAsync(
            async () => await StatusAsync() == HealthStatus.Degraded,
            "the health check to report the reconnect"
        );
        proxy.Down = false;
        await Wait.UntilAsync(
            async () => await StatusAsync() == HealthStatus.Healthy,
            "the client to reconnect"
        );

        await Wait.For(host.StopAsync(Wait.Ct));
        Assert.Equal(HealthStatus.Unhealthy, await StatusAsync());
    }

    /// <summary>Records the category of each logger that logs the connect.</summary>
    private sealed class ConnectedLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<string> Categories { get; } = new();

        public ILogger CreateLogger(string categoryName) =>
            new LogHook("Connected", () => Categories.Enqueue(categoryName));

        public void Dispose() { }
    }
}
