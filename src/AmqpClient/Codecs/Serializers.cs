using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace CloudAMQP.Amqp;

/// <summary>
/// Serializes message bodies as JSON with System.Text.Json, for <c>application/json</c>.
/// </summary>
/// <remarks>
/// Trimmed and Native AOT apps have no reflection-based serialization. In such an app, pass the
/// options of a source-generated
/// <see cref="System.Text.Json.Serialization.JsonSerializerContext"/> that has each type you
/// publish or parse. Without options, a serialize or deserialize there throws
/// <see cref="NotSupportedException"/>.
/// </remarks>
/// <example>
/// <code language="csharp">
/// var codecs = new MessageCodecs()
///     .AddSerializer(new JsonMessageSerializer(AppJsonContext.Default.Options));
/// </code>
/// </example>
/// <param name="options">
/// Serializer options. Default: <see cref="JsonSerializerOptions.Web"/> (camelCase).
/// </param>
public sealed class JsonMessageSerializer(JsonSerializerOptions? options = null)
    : IMessageSerializer
{
    private const string AotJustification =
        "JsonSerializerOptions.Web is used only when reflection-based serialization is on";

    /// <inheritdoc/>
    public string ContentType => "application/json";

    /// <inheritdoc/>
    /// <exception cref="NotSupportedException">
    /// Reflection-based serialization is off in this app and no options were given.
    /// </exception>
    public void Serialize<T>(T value, IBufferWriter<byte> output)
    {
        using var writer = new Utf8JsonWriter(output);
        JsonSerializer.Serialize(writer, value, TypeInfo<T>());
    }

    /// <inheritdoc/>
    /// <exception cref="NotSupportedException">
    /// Reflection-based serialization is off in this app and no options were given.
    /// </exception>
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

/// <summary>Serializes message bodies as UTF-8 text, for <c>text/plain</c>.</summary>
/// <remarks>
/// It serializes a value with <see cref="object.ToString"/>, and a null value as an empty body.
/// It deserializes only to <see cref="string"/> or <see cref="object"/>.
/// </remarks>
public sealed class TextMessageSerializer : IMessageSerializer
{
    /// <inheritdoc/>
    public string ContentType => "text/plain";

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="output"/> is null.</exception>
    public void Serialize<T>(T value, IBufferWriter<byte> output)
    {
        ArgumentNullException.ThrowIfNull(output);
        Encoding.UTF8.GetBytes(value?.ToString() ?? "", output);
    }

    /// <inheritdoc/>
    /// <exception cref="NotSupportedException">
    /// <typeparamref name="T"/> is not <see cref="string"/> or <see cref="object"/>.
    /// </exception>
    public T? Deserialize<T>(ReadOnlyMemory<byte> body)
    {
        if (typeof(T) != typeof(string) && typeof(T) != typeof(object))
            throw new NotSupportedException(
                $"text/plain can only be read as string, not {typeof(T).Name}"
            );
        return (T)(object)Encoding.UTF8.GetString(body.Span);
    }
}
