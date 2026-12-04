using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace CloudAMQP.Amqp;

/// <summary>
/// JSON with System.Text.Json. For Native AOT, pass options with a source-generated
/// <see cref="System.Text.Json.Serialization.JsonSerializerContext"/> as the type info resolver.
/// </summary>
/// <param name="options">Serializer options. Default: web defaults (camelCase).</param>
public sealed class JsonMessageSerializer(JsonSerializerOptions? options = null)
    : IMessageSerializer
{
    private readonly JsonSerializerOptions _options = options ?? DefaultOptions;

    private const string AotJustification =
        "Under AOT, GetTypeInfo throws a clear error that asks for a TypeInfoResolver";

    private static readonly JsonSerializerOptions DefaultOptions = CreateDefaultOptions();

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = AotJustification)]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = AotJustification)]
    private static JsonSerializerOptions CreateDefaultOptions()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        options.MakeReadOnly(populateMissingResolver: true);
        return options;
    }

    /// <inheritdoc/>
    public string ContentType => "application/json";

    /// <inheritdoc/>
    public void Serialize<T>(T value, IBufferWriter<byte> output)
    {
        using var writer = new Utf8JsonWriter(output);
        JsonSerializer.Serialize(writer, value, TypeInfo<T>());
    }

    /// <inheritdoc/>
    public T? Deserialize<T>(ReadOnlyMemory<byte> body) =>
        JsonSerializer.Deserialize(body.Span, TypeInfo<T>());

    private JsonTypeInfo<T> TypeInfo<T>() => (JsonTypeInfo<T>)_options.GetTypeInfo(typeof(T));
}

/// <summary>
/// UTF-8 text for <c>text/plain</c>. Serializes with <see cref="object.ToString"/>.
/// </summary>
public sealed class TextMessageSerializer : IMessageSerializer
{
    /// <inheritdoc/>
    public string ContentType => "text/plain";

    /// <inheritdoc/>
    public void Serialize<T>(T value, IBufferWriter<byte> output)
    {
        ArgumentNullException.ThrowIfNull(output);
        Encoding.UTF8.GetBytes(value?.ToString() ?? "", output);
    }

    /// <inheritdoc/>
    public T? Deserialize<T>(ReadOnlyMemory<byte> body)
    {
        if (typeof(T) != typeof(string) && typeof(T) != typeof(object))
            throw new NotSupportedException(
                $"text/plain can only be read as string, not {typeof(T).Name}"
            );
        return (T)(object)Encoding.UTF8.GetString(body.Span);
    }
}
