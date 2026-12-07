using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

internal sealed record Order(int OrderId, string CustomerName);

internal static class Wait
{
    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    public static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static Task<T> For<T>(Task<T> task) => task.WaitAsync(Timeout, Ct);

    public static Task For(Task task) => task.WaitAsync(Timeout, Ct);

    public static async Task UntilAsync(Func<bool> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow + Timeout;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException($"Timed out waiting for {what}");
            await Task.Delay(20, Ct);
        }
    }

    public static async Task UntilAsync(Func<Task<bool>> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow + Timeout;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException($"Timed out waiting for {what}");
            await Task.Delay(50, Ct);
        }
    }

    public static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static TaskCompletionSource<T> Signal<T>() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal static class Clients
{
    public static async Task<AmqpClient> StartAsync(
        string? uri = null,
        ClientOptions? options = null
    )
    {
        var client = new AmqpClient(uri ?? Broker.Uri, options);
        await client.StartAsync(Wait.Ct);
        return client;
    }

    /// <summary>
    /// A server-named queue that outlives its consumers, unlike the auto-delete default.
    /// </summary>
    public static Task<AmqpQueue> TempQueueAsync(
        this AmqpClient client,
        IReadOnlyDictionary<string, object?>? arguments = null
    ) =>
        client.QueueAsync(
            "",
            new QueueOptions { AutoDelete = false, Arguments = arguments },
            Wait.Ct
        );

    public static ClientOptions Fast(ClientOptions? options = null) =>
        (options ?? new ClientOptions()) with
        {
            ReconnectDelay = TimeSpan.FromMilliseconds(50),
            MaxReconnectDelay = TimeSpan.FromMilliseconds(500),
        };

    public static MessageCodecs Encrypted(
        byte keyByte,
        string keyId = "k1",
        bool requireEncryption = true
    ) =>
        new MessageCodecs().AddTransform(
            new AesGcmEncryption(new StaticKeyRing(keyId, Key(keyByte)))
            {
                RequireEncryption = requireEncryption,
            }
        );

    public static byte[] Key(byte value) => Enumerable.Repeat(value, 32).ToArray();

    /// <summary>
    /// Live message and consumer counts from a passive declare on the client's connection.
    /// </summary>
    public static async Task<QueueDeclareResult> PassiveDeclareAsync(
        this AmqpClient client,
        string queue
    )
    {
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);
        QueueDeclareResult result = await channel.QueueDeclareAsync(
            queue,
            passive: true,
            cancellationToken: Wait.Ct
        );
        await channel.CloseAsync();
        return result;
    }
}

/// <summary>
/// The management HTTP API, to inspect and change broker state behind the client's back.
/// </summary>
internal static class Mgmt
{
    private static readonly HttpClient Http = CreateHttp();

    private static HttpClient CreateHttp()
    {
        var http = new HttpClient
        {
            BaseAddress = new Uri(Broker.MgmtUri, "api/"),
            Timeout = TimeSpan.FromSeconds(10),
        };
        http.DefaultRequestHeaders.Authorization = Broker.MgmtAuthorization;
        return http;
    }

    private static string Path(string kind, string name) =>
        $"{kind}/{Broker.MgmtVhost}/{Uri.EscapeDataString(name)}";

    public static Task<JsonElement?> QueueAsync(string name) => GetAsync(Path("queues", name));

    /// <summary>A message or consumer count of the queue, or null until the broker reports it.</summary>
    public static async Task<int?> QueueCountAsync(string name, string field)
    {
        JsonElement? queue = await QueueAsync(name);
        if (queue is null || !queue.Value.TryGetProperty(field, out JsonElement count))
            return null;
        return count.GetInt32();
    }

    public static Task<int?> UnackedAsync(string queue) =>
        QueueCountAsync(queue, "messages_unacknowledged");

    public static Task<JsonElement?> ExchangeAsync(string name) =>
        GetAsync(Path("exchanges", name));

    public static async Task<JsonElement[]> QueueBindingsAsync(string queue) =>
        (await GetAsync(Path("queues", queue) + "/bindings"))?.EnumerateArray().ToArray() ?? [];

    public static async Task<JsonElement[]> ExchangeSourceBindingsAsync(string exchange) =>
        (await GetAsync(Path("exchanges", exchange) + "/bindings/source"))
            ?.EnumerateArray()
            .ToArray()
        ?? [];

    public static Task DeleteQueueAsync(string name) => DeleteAsync(Path("queues", name));

    public static Task DeleteExchangeAsync(string name) => DeleteAsync(Path("exchanges", name));

    private static async Task<JsonElement?> GetAsync(string path)
    {
        using HttpResponseMessage response = await Http.GetAsync(path, CancellationToken.None);
        if (response.StatusCode == HttpStatusCode.NotFound)
            return null;
        response.EnsureSuccessStatusCode();
        string json = await response.Content.ReadAsStringAsync(CancellationToken.None);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static async Task DeleteAsync(string path)
    {
        using HttpResponseMessage response = await Http.DeleteAsync(path, CancellationToken.None);
        if (response.StatusCode != HttpStatusCode.NotFound)
            response.EnsureSuccessStatusCode();
    }
}

/// <summary>Unique queue and exchange names, deleted from the broker on dispose.</summary>
internal sealed class Names : IAsyncDisposable
{
    private readonly List<string> _queues = [];
    private readonly List<string> _exchanges = [];

    public string Queue(string prefix)
    {
        string name = Broker.Name(prefix);
        _queues.Add(name);
        return name;
    }

    public string Exchange(string prefix)
    {
        string name = Broker.Name(prefix);
        _exchanges.Add(name);
        return name;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (string q in _queues)
            await Mgmt.DeleteQueueAsync(q);
        foreach (string x in _exchanges)
            await Mgmt.DeleteExchangeAsync(x);
    }
}

internal static class Bytes
{
    public static bool Contains(ReadOnlyMemory<byte> haystack, string needle) =>
        haystack.Span.IndexOf(Encoding.UTF8.GetBytes(needle)) >= 0;
}

/// <summary>Leaves the body as it is and runs a callback with the token it is given.</summary>
internal sealed class HookTransform(
    Func<CancellationToken, Task>? encode = null,
    Func<CancellationToken, Task>? decode = null
) : IMessageTransform
{
    public async ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        if (encode is not null)
            await encode(cancellationToken);
        return body;
    }

    public async ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        if (decode is not null)
            await decode(cancellationToken);
        return body;
    }
}

/// <summary>Runs a callback for each log message with the event name.</summary>
internal sealed class LogHook(string eventName, Action hook) : ILogger
{
    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    )
    {
        if (eventId.Name == eventName)
            hook();
    }
}
