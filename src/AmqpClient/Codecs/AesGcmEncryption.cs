using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>Supplies encryption keys by ID, for example from a key management service.</summary>
/// <remarks>
/// Each message gets a random 96-bit nonce, so rotate the current key before it has encrypted
/// 2^32 messages (NIST SP 800-38D), counted over all publishers that share it.
/// <see cref="GetKeyAsync"/> runs for every message, so a provider can count them.
/// </remarks>
public interface IEncryptionKeyProvider
{
    /// <summary>ID of the key to encrypt new messages with.</summary>
    string CurrentKeyId { get; }

    /// <summary>Returns the 32-byte AES-256 key with the ID <paramref name="keyId"/>.</summary>
    /// <param name="keyId">
    /// ID of the key, from <see cref="CurrentKeyId"/> or from a message.
    /// </param>
    /// <param name="cancellationToken">Cancels the lookup.</param>
    /// <returns>The 32-byte key.</returns>
    /// <remarks>
    /// <para>This method runs for every message, so cache the keys. A key of another length fails
    /// the publish with <see cref="InvalidOperationException"/> and the decryption with
    /// <see cref="MessageDecodeException"/>.</para>
    /// <para>Throw <see cref="MessageDecodeException"/> for a key ID that does not exist, as
    /// <see cref="StaticKeyRing"/> does. The message can never be decrypted, so the client rejects
    /// it without requeue. <see cref="CryptographicException"/> and
    /// <see cref="System.IO.InvalidDataException"/> count the same. Any other exception counts as
    /// a transient failure, for example when a key management service does not answer. A
    /// subscription then waits and requeues the message, as described on
    /// <see cref="IMessageTransform.DecodeAsync"/>.</para>
    /// </remarks>
    ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(string keyId, CancellationToken cancellationToken);
}

/// <summary>A fixed set of encryption keys in memory.</summary>
/// <remarks>
/// To rotate keys, add the new key and set <see cref="CurrentKeyId"/> to its ID. Keep the old
/// keys until every message encrypted with them is consumed.
/// </remarks>
/// <example>
/// <code language="csharp">
/// var keys = new StaticKeyRing("key-2026-12", oldKey).Add("key-2027-01", newKey);
/// keys.CurrentKeyId = "key-2027-01"; // new messages use the new key, old messages still decrypt
/// </code>
/// </example>
public sealed class StaticKeyRing : IEncryptionKeyProvider
{
    // Concurrent, because keys can be added while publishers and consumers read them
    private readonly ConcurrentDictionary<string, ReadOnlyMemory<byte>> _keys = new(
        StringComparer.Ordinal
    );

    /// <summary>Creates a key ring with one key, which becomes the current key.</summary>
    /// <param name="keyId">ID of the key. The client sends it with each encrypted message.</param>
    /// <param name="key">The 32-byte AES-256 key.</param>
    /// <exception cref="ArgumentException">
    /// <paramref name="keyId"/> is null or empty, or <paramref name="key"/> is not 32 bytes.
    /// </exception>
    public StaticKeyRing(string keyId, ReadOnlyMemory<byte> key)
    {
        Add(keyId, key);
        CurrentKeyId = keyId;
    }

    /// <inheritdoc/>
    public string CurrentKeyId
    {
        get => Volatile.Read(ref _currentKeyId);
        set => Volatile.Write(ref _currentKeyId, value);
    }

    private string _currentKeyId = "";

    /// <summary>
    /// Adds a key for decryption. Set <see cref="CurrentKeyId"/> to encrypt with it.
    /// </summary>
    /// <param name="keyId">ID of the key. A key with the same ID is replaced.</param>
    /// <param name="key">The 32-byte AES-256 key.</param>
    /// <returns>This key ring, to chain calls.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="keyId"/> is null or empty, or <paramref name="key"/> is not 32 bytes.
    /// </exception>
    public StaticKeyRing Add(string keyId, ReadOnlyMemory<byte> key)
    {
        ArgumentException.ThrowIfNullOrEmpty(keyId);
        if (key.Length != 32)
            throw new ArgumentException(
                $"AES-256 keys are 32 bytes, got {key.Length}",
                nameof(key)
            );
        _keys[keyId] = key.ToArray();
        return this;
    }

    /// <inheritdoc/>
    /// <exception cref="MessageDecodeException">
    /// No key has the ID <paramref name="keyId"/>.
    /// </exception>
    public ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(
        string keyId,
        CancellationToken cancellationToken
    ) =>
        _keys.TryGetValue(keyId, out ReadOnlyMemory<byte> key)
            ? ValueTask.FromResult(key)
            : throw new MessageDecodeException($"Unknown encryption key ID '{keyId}'");
}

/// <summary>
/// Encrypts message bodies with AES-256-GCM, so the broker only stores ciphertext.
/// </summary>
/// <remarks>
/// <para>Body on the wire: 12-byte nonce, ciphertext, 16-byte tag. The headers <c>x-encryption</c>
/// (<c>aes-256-gcm</c>) and <c>x-encryption-key-id</c> mark encrypted messages.</para>
/// <para>The key ID, content type, content encoding, message ID and correlation ID are
/// authenticated, so changing them makes decryption fail. So are the
/// <see cref="MessageContext.RpcRole"/> and the <see cref="MessageContext.RpcQueue"/>, which are
/// not sent: each side knows them from the method it calls and the queue it calls or serves. A
/// ciphertext therefore can't be moved to another RPC call or RPC queue, a plain message can't be
/// used as an RPC request or reply, and an RPC request can't be sent back as its own reply.</para>
/// <para>Not authenticated:</para>
/// <list type="bullet">
/// <item>The exchange and routing key, so dead-lettered messages still decrypt (an RPC request
/// only with its RPC role and queue).</item>
/// <item>Reply-to, because the broker rewrites it for direct reply-to.</item>
/// <item>Timestamp and expiration, because a broker can change them.</item>
/// <item>The other properties and headers.</item>
/// </list>
/// <para>An unchanged message that is published again to the same destination decrypts again: the
/// encryption can't detect a replay. A consumer that must not act twice on a message has to
/// deduplicate, for example by message ID.</para>
/// <para>Associated data: the algorithm name, key ID, content type, content encoding, message ID,
/// correlation ID, RPC role (<c>request</c>, <c>reply</c> or empty) and RPC queue, in that order.
/// Each is its UTF-8 length as a 32-bit big-endian integer and then its UTF-8 bytes. A missing
/// value has length 0, so it counts as the same value as an empty one. A change to this list
/// breaks the format: no other version can decrypt the messages, so it needs a new
/// <see cref="Algorithm"/> label.</para>
/// <para>Add this transform after compression: ciphertext does not compress. A transform that is
/// added after this one must not change the authenticated properties. If it does, the publish
/// fails with <see cref="InvalidOperationException"/>.</para>
/// </remarks>
/// <example>
/// <code language="csharp">
/// // 32 bytes
/// byte[] key = Convert.FromBase64String(Environment.GetEnvironmentVariable("AMQP_KEY")!);
/// var keys = new StaticKeyRing("key-2026-12", key);
///
/// var codecs = new MessageCodecs()
///     .AddTransform(new GzipTransform { CompressAll = true }) // compress first
///     .AddTransform(new AesGcmEncryption(keys));
///
/// var clientOptions = new ClientOptions { Codecs = codecs };
/// await using var client = new AmqpClient("amqp://localhost", clientOptions);
/// </code>
/// </example>
/// <param name="keys">Supplies the keys to encrypt and decrypt with. Must not be null.</param>
public sealed class AesGcmEncryption(IEncryptionKeyProvider keys) : IMessageTransform
{
    /// <summary>Header that names the algorithm.</summary>
    public const string AlgorithmHeader = "x-encryption";

    /// <summary>Header that names the key.</summary>
    public const string KeyIdHeader = "x-encryption-key-id";

    /// <summary>Value of <see cref="AlgorithmHeader"/>.</summary>
    public const string Algorithm = "aes-256-gcm";

    private const int KeySize = 32;
    private const int NonceSize = 12;
    private const int TagSize = 16;

    private readonly IEncryptionKeyProvider _keys = keys
        ?? throw new ArgumentNullException(nameof(keys));

    /// <summary>Creates the transform with a single key.</summary>
    /// <param name="keyId">ID of the key. The client sends it with each encrypted message.</param>
    /// <param name="key">The 32-byte AES-256 key.</param>
    /// <exception cref="ArgumentException">
    /// <paramref name="keyId"/> is null or empty, or <paramref name="key"/> is not 32 bytes.
    /// </exception>
    public AesGcmEncryption(string keyId, ReadOnlyMemory<byte> key)
        : this(new StaticKeyRing(keyId, key)) { }

    /// <summary>Fail on messages that are not encrypted. Default <c>true</c>.</summary>
    /// <remarks>
    /// With the default, a plaintext message can't be mistaken for a verified one.
    /// </remarks>
    public bool RequireEncryption { get; init; } = true;

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is null.</exception>
    /// <exception cref="InvalidOperationException">The current key is not 32 bytes.</exception>
    public async ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        string keyId = _keys.CurrentKeyId;
        ReadOnlyMemory<byte> key = await _keys
            .GetKeyAsync(keyId, cancellationToken)
            .ConfigureAwait(false);
        if (key.Length != KeySize)
            throw new InvalidOperationException(
                $"Encryption key '{keyId}' is {key.Length} bytes, AES-256 keys are {KeySize}"
            );
        MessageProperties p = context.Properties;
        var headers = p.Headers is null
            ? new Dictionary<string, object?>()
            : new Dictionary<string, object?>(p.Headers);
        headers[AlgorithmHeader] = Algorithm;
        headers[KeyIdHeader] = keyId;
        p.Headers = headers;

        byte[] output = GC.AllocateUninitializedArray<byte>(NonceSize + body.Length + TagSize);
        Span<byte> nonce = output.AsSpan(0, NonceSize);
        RandomNumberGenerator.Fill(nonce);
        using var aes = new AesGcm(key.Span, TagSize);
        aes.Encrypt(
            nonce,
            body.Span,
            output.AsSpan(NonceSize, body.Length),
            output.AsSpan(NonceSize + body.Length),
            AssociatedData(context)
        );
        return output;
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is null.</exception>
    /// <exception cref="MessageDecodeException">
    /// The message is not encrypted and <see cref="RequireEncryption"/> is <c>true</c>, has an
    /// unknown algorithm, has no key ID, or is too short. Also when its key is not 32 bytes, or
    /// the body does not decrypt with the key.
    /// </exception>
    public async ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        MessageProperties p = context.Properties;
        object? algorithm = null;
        if (p.Headers?.TryGetValue(AlgorithmHeader, out algorithm) != true)
        {
            if (RequireEncryption)
                throw new MessageDecodeException("Message is not encrypted");
            return body;
        }
        if (algorithm as string != Algorithm)
            throw new MessageDecodeException($"Unsupported encryption '{algorithm}'");
        if (p.Headers!.TryGetValue(KeyIdHeader, out object? id) != true || id is not string keyId)
            throw new MessageDecodeException($"Encrypted message has no {KeyIdHeader} header");
        if (body.Length < NonceSize + TagSize)
            throw new MessageDecodeException($"Encrypted body is {body.Length} bytes, too short");

        ReadOnlyMemory<byte> key = await _keys
            .GetKeyAsync(keyId, cancellationToken)
            .ConfigureAwait(false);
        if (key.Length != KeySize)
            throw new MessageDecodeException(
                $"Encryption key '{keyId}' is {key.Length} bytes, AES-256 keys are {KeySize}"
            );
        int length = body.Length - NonceSize - TagSize;
        byte[] plaintext = GC.AllocateUninitializedArray<byte>(length);
        using var aes = new AesGcm(key.Span, TagSize);
        try
        {
            aes.Decrypt(
                body.Span[..NonceSize],
                body.Span.Slice(NonceSize, length),
                body.Span[^TagSize..],
                plaintext,
                AssociatedData(context)
            );
        }
        catch (AuthenticationTagMismatchException e)
        {
            throw new MessageDecodeException(
                $"Decryption with key '{keyId}' failed: wrong key or tampered message",
                e
            );
        }
        return plaintext;
    }

    internal static byte[] AssociatedData(MessageContext context)
    {
        MessageProperties p = context.Properties;
        object? algorithm = null;
        object? keyId = null;
        p.Headers?.TryGetValue(AlgorithmHeader, out algorithm);
        p.Headers?.TryGetValue(KeyIdHeader, out keyId);
        ReadOnlySpan<string?> fields =
        [
            algorithm as string,
            keyId as string,
            p.ContentType,
            p.ContentEncoding,
            p.MessageId,
            p.CorrelationId,
            context.RpcRole switch
            {
                RpcRole.None => null,
                RpcRole.Request => "request",
                RpcRole.Reply => "reply",
                _ => throw new ArgumentOutOfRangeException(nameof(context), context.RpcRole, null),
            },
            context.RpcQueue,
        ];
        int size = 0;
        foreach (string? field in fields)
            size += 4 + Encoding.UTF8.GetByteCount(field ?? "");
        byte[] data = new byte[size];
        int offset = 0;
        foreach (string? field in fields)
        {
            int length = Encoding.UTF8.GetBytes(field ?? "", data.AsSpan(offset + 4));
            BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(offset), length);
            offset += 4 + length;
        }
        return data;
    }
}
