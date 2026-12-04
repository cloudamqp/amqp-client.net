using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace CloudAMQP.Amqp;

/// <summary>
/// JSON with System.Text.Json. Trimmed and Native AOT apps have no reflection-based serialization:
/// there, pass the options of a source-generated
/// <see cref="System.Text.Json.Serialization.JsonSerializerContext"/>.
/// </summary>
/// <param name="options">Serializer options. Default: web defaults (camelCase).</param>
public sealed class JsonMessageSerializer(JsonSerializerOptions? options = null)
    : IMessageSerializer
{
    private const string AotJustification =
        "JsonSerializerOptions.Web is used only when reflection-based serialization is on";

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

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = AotJustification)]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = AotJustification)]
    private JsonTypeInfo<T> TypeInfo<T>()
    {
        if (options is null && !JsonSerializer.IsReflectionEnabledByDefault)
            throw new NotSupportedException(
                $"No JSON type info for {typeof(T)}, because reflection-based serialization is "
                    + "off in this app (the default when trimmed or published as Native AOT). "
                    + "Add a JsonMessageSerializer with the options of a source-generated "
                    + "JsonSerializerContext to ClientOptions.Codecs. For a message from the "
                    + "low-level API, deserialize Message.Body with that context."
            );
        return (JsonTypeInfo<T>)(options ?? JsonSerializerOptions.Web).GetTypeInfo(typeof(T));
    }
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
