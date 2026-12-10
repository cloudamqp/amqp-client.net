using System.Text.Json;
using System.Text.Json.Serialization;
using CloudAMQP.Amqp;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// Runs the client the way a trimmed or Native AOT app does: without reflection-based JSON.
// A failed check throws, so the exit code is not 0.
if (JsonSerializer.IsReflectionEnabledByDefault)
    throw new InvalidOperationException("Reflection-based JSON must be off for this check");

string url = Environment.GetEnvironmentVariable("AMQP_URL") ?? "amqp://guest:guest@localhost";
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
CancellationToken ct = timeout.Token;
var order = new Order(42, "book");

await using (var client = new AmqpClient(url))
{
    await client.StartAsync(ct);

    Message text = await RoundTripAsync(client, "hello", null, ct);
    Expect("hello", text.Parse<string>());

    try
    {
        await client.PublishAsync(order, "", "aot-check", cancellationToken: ct);
        throw new InvalidOperationException("Published an object without JSON type info");
    }
    catch (NotSupportedException e)
        when (e.Message.Contains(nameof(JsonSerializerContext), StringComparison.Ordinal)) { }

    var json = new MessageProperties { ContentType = "application/json" };
    Message untyped = await RoundTripAsync(client, """{"id":42,"item":"book"}""", json, ct);
    try
    {
        untyped.Parse<Order>();
        throw new InvalidOperationException("Parsed an object without JSON type info");
    }
    catch (MessageDecodeException e) when (e.InnerException is NotSupportedException) { }
}

var codecs = new MessageCodecs().AddSerializer(
    new JsonMessageSerializer(CheckJsonContext.Default.Options)
);
await using (var client = new AmqpClient(url, new ClientOptions { Codecs = codecs }))
{
    await client.StartAsync(ct);

    Message typed = await RoundTripAsync(client, order, null, ct);
    Expect("application/json", typed.Properties.ContentType);
    Expect("""{"id":42,"item":"book"}""", typed.BodyString);
    Expect(order, typed.Parse<Order>());
}

HostApplicationBuilder builder = Host.CreateEmptyApplicationBuilder(new());
builder.Configuration["ConnectionStrings:Amqp"] = url;
builder.Services.AddAmqpClient();
using (IHost host = builder.Build())
{
    await host.StartAsync(ct);
    var client = host.Services.GetRequiredService<AmqpClient>();
    Expect(true, client.IsConnected);

    Message hosted = await RoundTripAsync(client, "hosted", null, ct);
    Expect("hosted", hosted.Parse<string>());
    await host.StopAsync(ct);
}

Console.WriteLine("OK: strings, source-generated JSON and AddAmqpClient work without reflection");

static async Task<Message> RoundTripAsync<T>(
    AmqpClient client,
    T body,
    MessageProperties? properties,
    CancellationToken ct
)
{
    AmqpQueue queue = await client.QueueAsync(cancellationToken: ct);
    await queue.PublishAsync(body, properties, cancellationToken: ct);
    await foreach (Message message in queue.ConsumeAsync(cancellationToken: ct))
    {
        await message.AckAsync(ct);
        return message;
    }
    throw new InvalidOperationException("The consumer stopped without a message");
}

static void Expect<T>(T expected, T actual)
{
    if (!EqualityComparer<T>.Default.Equals(expected, actual))
        throw new InvalidOperationException($"Expected {expected}, got {actual}");
}

internal sealed record Order(int Id, string Item);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(Order))]
internal sealed partial class CheckJsonContext : JsonSerializerContext;
