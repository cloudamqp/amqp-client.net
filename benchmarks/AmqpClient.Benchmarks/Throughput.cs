using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace CloudAMQP.Amqp.Benchmarks;

/// <summary>
/// Publish and consume throughput against a real broker, for this client and RabbitMQ.Client.
/// Reports messages per second and bytes allocated per message.
/// </summary>
internal static class Throughput
{
    private sealed record Settings(string Uri, int Messages, int Size, int Concurrency);

    public static async Task RunAsync(string[] args)
    {
        var settings = new Settings(
            Arg(args, "--uri", "amqp://guest:guest@localhost:5672/"),
            int.Parse(
                Arg(args, "--messages", "200000"),
                System.Globalization.CultureInfo.InvariantCulture
            ),
            int.Parse(Arg(args, "--size", "16"), System.Globalization.CultureInfo.InvariantCulture),
            int.Parse(
                Arg(args, "--concurrency", "64"),
                System.Globalization.CultureInfo.InvariantCulture
            )
        );
        Console.WriteLine(
            $"{settings.Messages} messages of {settings.Size} bytes, "
                + $"{settings.Concurrency} concurrent confirm publishers"
        );
        Console.WriteLine($"{"Scenario", -34} {"Client", -18} {"msg/s", 12} {"B alloc/msg", 12}");
        foreach (var (name, run) in Scenarios())
        {
            foreach (var (client, scenario) in run)
            {
                await scenario(settings); // Warm up JIT and connections
                var (elapsed, allocated) = await MeasureAsync(() => scenario(settings));
                Console.WriteLine(
                    $"{name, -34} {client, -18} {settings.Messages / elapsed.TotalSeconds, 12:N0} "
                        + $"{(double)allocated / settings.Messages, 12:N0}"
                );
            }
        }
    }

    private static IEnumerable<(string, (string, Func<Settings, Task>)[])> Scenarios()
    {
        yield return (
            "publish, no confirms",
            [("CloudAMQP", OursPublishAsync), ("RabbitMQ.Client", TheirsPublishAsync)]
        );
        yield return (
            "publish, confirm each (concurrent)",
            [("CloudAMQP", OursConfirmAsync), ("RabbitMQ.Client", TheirsConfirmAsync)]
        );
        yield return (
            "consume and ack",
            [("CloudAMQP", OursConsumeAsync), ("RabbitMQ.Client", TheirsConsumeAsync)]
        );
    }

    private static async Task<(TimeSpan, long)> MeasureAsync(Func<Task> action)
    {
        GC.Collect();
        long before = GC.GetTotalAllocatedBytes(precise: true);
        var stopwatch = Stopwatch.StartNew();
        await action();
        stopwatch.Stop();
        return (stopwatch.Elapsed, GC.GetTotalAllocatedBytes(precise: true) - before);
    }

    private static string Arg(string[] args, string name, string fallback)
    {
        int i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? args[i + 1] : fallback;
    }

    // ---- CloudAMQP.AmqpClient ----

    private static async Task OursPublishAsync(Settings s)
    {
        await using var conn = await AmqpConnection.ConnectAsync(s.Uri);
        var ch = await conn.OpenChannelAsync();
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        for (int i = 0; i < s.Messages; i++)
            await ch.BasicPublishAsync(body, "", q.QueueName);
        await WaitForCountAsync(() => OursCountAsync(ch, q.QueueName), s.Messages);
    }

    private static async Task<uint> OursCountAsync(AmqpChannel ch, string queue) =>
        (await ch.QueueDeclareAsync(queue, passive: true)).MessageCount;

    private static async Task OursConfirmAsync(Settings s)
    {
        await using var conn = await AmqpConnection.ConnectAsync(s.Uri);
        var ch = await conn.OpenChannelAsync();
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        int perTask = s.Messages / s.Concurrency;
        await Task.WhenAll(
            Enumerable
                .Range(0, s.Concurrency)
                .Select(async _ =>
                {
                    for (int i = 0; i < perTask; i++)
                        await ch.BasicPublishConfirmAsync(body, "", q.QueueName);
                })
        );
    }

    private static async Task OursConsumeAsync(Settings s)
    {
        await using var conn = await AmqpConnection.ConnectAsync(s.Uri);
        var ch = await conn.OpenChannelAsync();
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        for (int i = 0; i < s.Messages; i++)
            await ch.BasicPublishAsync(body, "", q.QueueName);
        await WaitForCountAsync(() => OursCountAsync(ch, q.QueueName), s.Messages);
        await ch.BasicQosAsync(1000);
        var consumer = await ch.BasicConsumeAsync(q.QueueName);
        int received = 0;
        await foreach (var msg in consumer.ReadAllAsync())
        {
            await msg.AckAsync();
            if (++received == s.Messages)
                break;
        }
    }

    // ---- RabbitMQ.Client ----

    private static async Task<IConnection> TheirConnectionAsync(Settings s) =>
        await new ConnectionFactory { Uri = new Uri(s.Uri) }.CreateConnectionAsync();

    private static async Task TheirsPublishAsync(Settings s)
    {
        await using var conn = await TheirConnectionAsync(s);
        await using var ch = await conn.CreateChannelAsync();
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        for (int i = 0; i < s.Messages; i++)
            await ch.BasicPublishAsync("", q.QueueName, body);
        await WaitForCountAsync(
            async () => (await ch.QueueDeclarePassiveAsync(q.QueueName)).MessageCount,
            s.Messages
        );
    }

    private static async Task TheirsConfirmAsync(Settings s)
    {
        await using var conn = await TheirConnectionAsync(s);
        await using var ch = await conn.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true
            )
        );
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        int perTask = s.Messages / s.Concurrency;
        await Task.WhenAll(
            Enumerable
                .Range(0, s.Concurrency)
                .Select(async _ =>
                {
                    for (int i = 0; i < perTask; i++)
                        await ch.BasicPublishAsync("", q.QueueName, body);
                })
        );
    }

    private static async Task TheirsConsumeAsync(Settings s)
    {
        await using var conn = await TheirConnectionAsync(s);
        await using var ch = await conn.CreateChannelAsync();
        var q = await ch.QueueDeclareAsync("", durable: false, exclusive: true, autoDelete: true);
        byte[] body = new byte[s.Size];
        for (int i = 0; i < s.Messages; i++)
            await ch.BasicPublishAsync("", q.QueueName, body);
        await WaitForCountAsync(
            async () => (await ch.QueueDeclarePassiveAsync(q.QueueName)).MessageCount,
            s.Messages
        );
        await ch.BasicQosAsync(0, 1000, false);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int received = 0;
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            await ch.BasicAckAsync(ea.DeliveryTag, false);
            if (++received == s.Messages)
                done.TrySetResult();
        };
        await ch.BasicConsumeAsync(q.QueueName, false, consumer);
        await done.Task;
    }

    private static async Task WaitForCountAsync(Func<Task<uint>> count, int expected)
    {
        while (await count() < expected)
            await Task.Delay(5);
    }
}
