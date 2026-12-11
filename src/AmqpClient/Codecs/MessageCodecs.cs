using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>
/// Turns objects into message bodies and back, selected by the content type property.
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// Content type this serializer handles, for example <c>application/json</c>.
    /// </summary>
    string ContentType { get; }

    /// <summary>Writes <paramref name="value"/> to <paramref name="output"/>.</summary>
    /// <typeparam name="T">Type of the value.</typeparam>
    /// <param name="value">The value to serialize.</param>
    /// <param name="output">Receives the bytes of the message body.</param>
    void Serialize<T>(T value, IBufferWriter<byte> output);

    /// <summary>Reads a <typeparamref name="T"/> from <paramref name="body"/>.</summary>
    /// <typeparam name="T">Type to deserialize to.</typeparam>
    /// <param name="body">The message body, after the transforms.</param>
    /// <returns>The deserialized value.</returns>
    /// <remarks>
    /// For a body that can never be read, throw <see cref="MessageDecodeException"/>,
    /// <see cref="JsonException"/> or <see cref="NotSupportedException"/>:
    /// <see cref="Message.Parse{T}"/> throws them as <see cref="MessageDecodeException"/>, and a
    /// subscription rejects the message without requeue when its handler lets that exception
    /// through. <see cref="Message.Parse{T}"/> throws any other exception as it is, and a
    /// subscription handles it like any other exception of its handler (see
    /// <see cref="SubscribeOptions.RequeueOnReject"/>).
    /// </remarks>
    T? Deserialize<T>(ReadOnlyMemory<byte> body);
}

/// <summary>
/// Changes the bytes of a message body, for example to compress or encrypt it.
/// </summary>
/// <remarks>
/// Transforms run in the order they were added on publish, and in reverse order on consume. Each
/// transform reads the properties to decide whether it applies, and can change them (headers,
/// content encoding). A transform that runs after <see cref="AesGcmEncryption"/> on publish must
/// not change the properties that the encryption authenticates.
/// </remarks>
public interface IMessageTransform
{
    /// <summary>Transforms an outgoing body.</summary>
    /// <param name="body">The body from the serializer or from the previous transform.</param>
    /// <param name="context">
    /// The properties, exchange, routing key and RPC role of the message.
    /// </param>
    /// <param name="cancellationToken">Cancels the transform.</param>
    /// <returns>The transformed body.</returns>
    ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    );

    /// <summary>Reverses <see cref="EncodeAsync"/> for an incoming body.</summary>
    /// <param name="body">The body as delivered, or from the previous transform.</param>
    /// <param name="context">
    /// The properties, exchange, routing key and RPC role of the message.
    /// </param>
    /// <param name="cancellationToken">Cancels the transform.</param>
    /// <returns>The decoded body.</returns>
    /// <remarks>
    /// Throw <see cref="MessageDecodeException"/> for a message that can never be decoded, for
    /// example a corrupt or tampered one: the client rejects it without requeue.
    /// <see cref="CryptographicException"/> and <see cref="InvalidDataException"/> count the same.
    /// Any other exception counts as a transient failure, for example when a key service does not
    /// answer or sends an error page that does not parse. A subscription,
    /// <see cref="AmqpClient.RpcServerAsync"/> and <see cref="AmqpQueue.ConsumeAsync"/> then wait
    /// and requeue the message, for as long as the
    /// failure lasts, also when <see cref="SubscribeOptions.RequeueOnReject"/> is false. The wait
    /// is 1 second after the first failure in a row and doubles up to 30 seconds. A successful
    /// decode resets it. <see cref="AmqpClient.GetAsync"/> puts the message back, unless it is
    /// redelivered, and throws the exception. With <see cref="SubscribeOptions.NoAck"/> or a get
    /// with no ack, the broker has already removed the message, so it is lost.
    /// </remarks>
    ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    );
}

/// <summary>
/// The data of a message that a transform reads: its properties, exchange, routing key and RPC
/// role. A transform can change the properties.
/// </summary>
/// <param name="Properties">Message properties. Changes on publish go to the broker.</param>
/// <param name="Exchange">Exchange the message is published to or was delivered from.</param>
/// <param name="RoutingKey">Routing key.</param>
public sealed record MessageContext(
    MessageProperties Properties,
    string Exchange,
    string RoutingKey
)
{
    /// <summary>
    /// The part the message plays in an RPC call. The client sets it from the method that
    /// publishes or consumes the message, not from the message, so a transform can authenticate
    /// it without sending it.
    /// </summary>
    public RpcRole RpcRole { get; init; }

    /// <summary>
    /// The queue of the RPC call, on the request and on the reply. Null when
    /// <see cref="RpcRole"/> is <see cref="RpcRole.None"/>.
    /// </summary>
    /// <remarks>
    /// This is the queue that <see cref="AmqpClient.RpcCallAsync"/> sends the request to and
    /// <see cref="AmqpClient.RpcServerAsync"/> consumes from. Like the role, the client sets it
    /// from the method, not from the message.
    /// </remarks>
    public string? RpcQueue { get; init; }
}

/// <summary>The part a message plays in an RPC call.</summary>
public enum RpcRole
{
    /// <summary>
    /// Not part of an RPC call of the client: published, consumed or fetched as a plain message.
    /// </summary>
    None,

    /// <summary>
    /// A request that <see cref="AmqpClient.RpcCallAsync"/> sends and
    /// <see cref="AmqpClient.RpcServerAsync"/> receives.
    /// </summary>
    Request,

    /// <summary>
    /// A reply that <see cref="AmqpClient.RpcServerAsync"/> sends and
    /// <see cref="AmqpClient.RpcCallAsync"/> receives.
    /// </summary>
    Reply,
}

/// <summary>
/// The serializers and transforms that <see cref="AmqpClient"/> uses.
/// </summary>
/// <remarks>
/// JSON (System.Text.Json) and <c>text/plain</c> are registered by default. Pass the codecs in
/// <see cref="ClientOptions.Codecs"/>, on the publishers and on the consumers.
/// </remarks>
/// <example>
/// <code language="csharp">
/// var codecs = new MessageCodecs()
///     .AddSerializer(new JsonMessageSerializer(
///         new JsonSerializerOptions(JsonSerializerDefaults.Web)
///         {
///             Converters = { new JsonStringEnumConverter() },
///         }))
///     .AddTransform(new GzipTransform { CompressAll = true });
///
/// var clientOptions = new ClientOptions { Codecs = codecs };
/// await using var client = new AmqpClient("amqp://localhost", clientOptions);
/// </code>
/// </example>
public sealed class MessageCodecs
{
    // Registration copies and swaps, so publishes and consumes that run at the same time read a
    // stable snapshot without a lock
    private readonly object _lock = new();
    private volatile Dictionary<string, IMessageSerializer> _serializers = new(
        StringComparer.OrdinalIgnoreCase
    );
    private volatile IMessageTransform[] _transforms = [];

    /// <summary>Creates codecs with the JSON and text serializers.</summary>
    public MessageCodecs()
    {
        AddSerializer(new JsonMessageSerializer());
        AddSerializer(new TextMessageSerializer());
    }

    internal static MessageCodecs Default { get; } = new();

    /// <summary>
    /// Content type for objects published without one. Default <c>application/json</c>.
    /// </summary>
    public string DefaultContentType { get; set; } = "application/json";

    /// <summary>Registers or replaces the serializer for its content type.</summary>
    /// <param name="serializer">
    /// The serializer. Its <see cref="IMessageSerializer.ContentType"/> is the key.
    /// </param>
    /// <returns>These codecs, to chain calls.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="serializer"/> is null.</exception>
    public MessageCodecs AddSerializer(IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        lock (_lock)
        {
            var serializers = new Dictionary<string, IMessageSerializer>(
                _serializers,
                StringComparer.OrdinalIgnoreCase
            );
            serializers[serializer.ContentType] = serializer;
            _serializers = serializers;
        }
        return this;
    }

    /// <summary>Adds a transform at the end of the pipeline.</summary>
    /// <param name="transform">The transform.</param>
    /// <returns>These codecs, to chain calls.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transform"/> is null.</exception>
    /// <remarks>
    /// Add compression before encryption. A publish fails with
    /// <see cref="InvalidOperationException"/> if a transform after
    /// <see cref="AesGcmEncryption"/> changes the content type, content encoding, message ID,
    /// correlation ID or an encryption header. No consumer could decrypt that message.
    /// </remarks>
    public MessageCodecs AddTransform(IMessageTransform transform)
    {
        ArgumentNullException.ThrowIfNull(transform);
        lock (_lock)
            _transforms = [.. _transforms, transform];
        return this;
    }

    /// <summary>The transforms, in publish order.</summary>
    public IReadOnlyList<IMessageTransform> Transforms => _transforms;

    internal ReadOnlyMemory<byte> Serialize<T>(T value, MessageProperties properties)
    {
        switch (value)
        {
            case null:
                return ReadOnlyMemory<byte>.Empty;
            case byte[] bytes:
                return bytes;
            case ReadOnlyMemory<byte> memory:
                return memory;
            case Memory<byte> memory:
                return memory;
            case string text:
                properties.ContentType ??= "text/plain";
                return Encoding.UTF8.GetBytes(text);
        }
        properties.ContentType ??= DefaultContentType;
        IMessageSerializer serializer = Find(properties.ContentType)
            ?? throw new NotSupportedException(
                $"No serializer for content type '{properties.ContentType}'"
            );
        var output = new ArrayBufferWriter<byte>();
        serializer.Serialize(value, output);
        return output.WrittenMemory;
    }

    internal async ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        IMessageTransform[] transforms = _transforms;
        byte[]? authenticated = null;
        for (int i = 0; i < transforms.Length; i++)
        {
            body = await transforms[i]
                .EncodeAsync(body, context, cancellationToken)
                .ConfigureAwait(false);
            if (
                authenticated is not null
                && !authenticated.AsSpan().SequenceEqual(AesGcmEncryption.AssociatedData(context))
            )
                throw new InvalidOperationException(
                    $"{transforms[i].GetType().Name} changed the content type, content encoding, "
                        + "message ID, correlation ID or an encryption header after "
                        + $"{nameof(AesGcmEncryption)} authenticated them, so no consumer could "
                        + "decrypt the message. Add it before the encryption."
                );
            if (transforms[i] is AesGcmEncryption && i < transforms.Length - 1)
                authenticated = AesGcmEncryption.AssociatedData(context);
        }
        return body;
    }

    /// <summary>
    /// Runs the transforms in reverse on a delivered message and replaces its body. Throws
    /// <see cref="Message.PropertiesError"/> if it is set.
    /// </summary>
    internal async ValueTask DecodeAsync(
        Message message,
        RpcRole rpcRole,
        string? rpcQueue,
        CancellationToken cancellationToken
    )
    {
        message.Codecs = this;
        if (message.PropertiesError is not null)
            throw message.PropertiesError;
        IMessageTransform[] transforms = _transforms;
        if (transforms.Length == 0)
            return;
        var context = new MessageContext(message.Properties, message.Exchange, message.RoutingKey)
        {
            RpcRole = rpcRole,
            RpcQueue = rpcQueue,
        };
        ReadOnlyMemory<byte> body = message.Body;
        try
        {
            for (int i = transforms.Length - 1; i >= 0; i--)
                body = await transforms[i]
                    .DecodeAsync(body, context, cancellationToken)
                    .ConfigureAwait(false);
        }
        catch (Exception e) when (e is CryptographicException or InvalidDataException)
        {
            throw new MessageDecodeException(
                $"Could not decode message {message.DeliveryTag} "
                    + $"from exchange '{message.Exchange}': {e.Message}",
                e
            );
        }
        message.Body = body;
    }

    internal T? Deserialize<T>(Message message)
    {
        if (typeof(T) == typeof(string))
            return (T)(object)message.BodyString;
        if (typeof(T) == typeof(byte[]))
            return (T)(object)message.Body.ToArray();
        if (typeof(T) == typeof(ReadOnlyMemory<byte>))
            return (T)(object)message.Body;
        string contentType = message.Properties.ContentType ?? DefaultContentType;
        try
        {
            IMessageSerializer serializer = Find(contentType)
                ?? throw new MessageDecodeException(
                    $"No serializer for content type '{contentType}'"
                );
            return serializer.Deserialize<T>(message.Body);
        }
        catch (Exception e) when (e is JsonException or NotSupportedException)
        {
            throw new MessageDecodeException(
                $"Could not deserialize {contentType} body as {typeof(T).Name}: {e.Message}",
                e
            );
        }
    }

    private IMessageSerializer? Find(string contentType)
    {
        int semicolon = contentType.IndexOf(';', StringComparison.Ordinal);
        string key = semicolon < 0 ? contentType : contentType[..semicolon].Trim();
        if (_serializers.TryGetValue(key, out IMessageSerializer? serializer))
            return serializer;
        if (
            key.EndsWith("+json", StringComparison.OrdinalIgnoreCase)
            && _serializers.TryGetValue("application/json", out serializer)
        )
            return serializer;
        return null;
    }
}
