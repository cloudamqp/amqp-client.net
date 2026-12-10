using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

/// <summary>
/// Base for low-level integration tests. Every test gets a token that cancels after 10 seconds, and
/// the connections and exchanges it creates are closed or deleted when it ends.
/// </summary>
public abstract class LowLevelTest : IAsyncDisposable
{
    protected static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly CancellationTokenSource _cts = CancellationTokenSource.CreateLinkedTokenSource(
        TestContext.Current.CancellationToken
    );
    private readonly List<AmqpConnection> _connections = [];
    private readonly List<string> _exchanges = [];

    protected LowLevelTest() => _cts.CancelAfter(Timeout);

    protected CancellationToken Ct => _cts.Token;

    protected static ConnectionOptions Options => ConnectionOptions.Parse(Broker.Uri);

    protected async Task<AmqpConnection> ConnectAsync(ConnectionOptions? options = null)
    {
        AmqpConnection conn = await AmqpConnection.ConnectAsync(options ?? Options, Ct);
        lock (_connections)
            _connections.Add(conn);
        return conn;
    }

    protected async Task<AmqpChannel> OpenChannelAsync() =>
        await (await ConnectAsync()).OpenChannelAsync(Ct);

    /// <summary>A server-named, exclusive queue that goes away with its connection.</summary>
    protected async Task<string> TempQueueAsync(
        AmqpChannel ch,
        IReadOnlyDictionary<string, object?>? arguments = null
    )
    {
        QueueDeclareResult q = await ch.QueueDeclareAsync(
            "",
            durable: false,
            exclusive: true,
            autoDelete: false,
            arguments: arguments,
            cancellationToken: Ct
        );
        return q.QueueName;
    }

    /// <summary>A unique exchange name, deleted when the test ends.</summary>
    protected string ExchangeName(string prefix)
    {
        string name = Broker.Name(prefix);
        _exchanges.Add(name);
        return name;
    }

    protected async Task<uint> MessageCountAsync(AmqpChannel ch, string queue) =>
        (await ch.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)).MessageCount;

    protected static TaskCompletionSource<T> Signal<T>() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Publishes and waits for the broker confirm, bounded by the test timeout.</summary>
    protected Task PublishConfirmedAsync(
        AmqpChannel ch,
        string exchange,
        string routingKey,
        byte[]? body = null,
        MessageProperties? properties = null
    ) =>
        ch.BasicPublishConfirmAsync(
                body ?? "m"u8.ToArray(),
                exchange,
                routingKey,
                properties,
                cancellationToken: Ct
            )
            .AsTask()
            .WaitAsync(Timeout, Ct);

    /// <summary>
    /// Publishes 1 MB messages in the background until a publish has waited 200 ms for the socket,
    /// so the write buffer is full. The returned publisher runs until a publish fails or
    /// <paramref name="cancellationToken"/> is cancelled.
    /// </summary>
    protected async Task<Task> PublishUntilBlockedAsync(
        AmqpChannel ch,
        string routingKey,
        CancellationToken cancellationToken
    )
    {
        byte[] body = new byte[1024 * 1024];
        int started = 0;
        int finished = 0;
        Task publisher = Task.Run(
            async () =>
            {
                while (true)
                {
                    Interlocked.Increment(ref started);
                    await ch.BasicPublishAsync(
                        body,
                        "",
                        routingKey,
                        cancellationToken: cancellationToken
                    );
                    Interlocked.Increment(ref finished);
                }
            },
            Ct
        );
        int finishedBefore;
        int startedBefore;
        do
        {
            finishedBefore = Volatile.Read(ref finished);
            startedBefore = Volatile.Read(ref started);
            await Task.Delay(200, Ct);
        } while (startedBefore == finishedBefore || Volatile.Read(ref finished) != finishedBefore);
        return publisher;
    }

    protected static byte[] RandomBytes(int length)
    {
        byte[] bytes = new byte[length];
        RandomNumberGenerator.Fill(bytes);
        return bytes;
    }

    protected static async Task<T> Within<T>(Task<T> task) => await task.WaitAsync(Timeout);

    protected static async Task Within(Task task) => await task.WaitAsync(Timeout);

    protected static Task Within(ValueTask task) => task.AsTask().WaitAsync(Timeout);

    public async ValueTask DisposeAsync()
    {
        if (_exchanges.Count > 0)
        {
            using var cts = new CancellationTokenSource(Timeout);
            await using AmqpConnection cleanup = await AmqpConnection.ConnectAsync(
                Broker.Uri,
                cts.Token
            );
            AmqpChannel ch = await cleanup.OpenChannelAsync(cts.Token);
            foreach (string name in _exchanges)
                await ch.ExchangeDeleteAsync(name, cancellationToken: cts.Token);
        }
        foreach (AmqpConnection conn in _connections)
            await conn.DisposeAsync().AsTask().WaitAsync(Timeout);
        _cts.Dispose();
        GC.SuppressFinalize(this);
    }
}

/// <summary>Reads broker state through the LavinMQ management HTTP API.</summary>
internal static class Management
{
    private static readonly HttpClient Http = CreateClient();

    private static HttpClient CreateClient()
    {
        var http = new HttpClient { BaseAddress = Broker.MgmtUri };
        http.DefaultRequestHeaders.Authorization = Broker.MgmtAuthorization;
        return http;
    }

    /// <summary>Waits until the broker lists a connection with this client-provided name.</summary>
    public static async Task<JsonElement> WaitForConnectionAsync(
        string connectionName,
        CancellationToken ct
    )
    {
        while (true)
        {
            using JsonDocument doc = await GetAsync("api/connections", ct);
            foreach (JsonElement conn in doc.RootElement.EnumerateArray())
            {
                if (
                    conn.TryGetProperty("client_properties", out JsonElement props)
                    && props.TryGetProperty("connection_name", out JsonElement name)
                    && name.GetString() == connectionName
                )
                {
                    return conn.Clone();
                }
            }
            await Task.Delay(100, ct);
        }
    }

    public static async Task CloseConnectionAsync(string brokerName, CancellationToken ct)
    {
        using HttpResponseMessage response = await Http.DeleteAsync(
            new Uri($"api/connections/{Uri.EscapeDataString(brokerName)}", UriKind.Relative),
            ct
        );
        response.EnsureSuccessStatusCode();
    }

    public static async Task<JsonElement> GetQueueAsync(string queue, CancellationToken ct)
    {
        using JsonDocument doc = await GetAsync(
            $"api/queues/{Broker.MgmtVhost}/{Uri.EscapeDataString(queue)}",
            ct
        );
        return doc.RootElement.Clone();
    }

    private static async Task<JsonDocument> GetAsync(string path, CancellationToken ct)
    {
        using HttpResponseMessage response = await Http.GetAsync(
            new Uri(path, UriKind.Relative),
            ct
        );
        response.EnsureSuccessStatusCode();
        await using Stream body = await response.Content.ReadAsStreamAsync(ct);
        return await JsonDocument.ParseAsync(body, cancellationToken: ct);
    }
}
