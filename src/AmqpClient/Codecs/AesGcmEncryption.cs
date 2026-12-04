using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>Supplies encryption keys by ID, for example from a key management service.</summary>
public interface IEncryptionKeyProvider
{
    /// <summary>ID of the key to encrypt new messages with.</summary>
    string CurrentKeyId { get; }

    /// <summary>
    /// Returns the 32-byte AES-256 key with this ID. Cache keys; this runs for every message.
    /// </summary>
    ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(string keyId, CancellationToken cancellationToken);
}

/// <summary>
/// A fixed set of keys in memory. To rotate, add the new key, make it current, and keep the old
/// keys until every message encrypted with them is consumed.
/// </summary>
public sealed class StaticKeyRing : IEncryptionKeyProvider
{
    // Concurrent, because keys can be added while publishers and consumers read them
    private readonly ConcurrentDictionary<string, ReadOnlyMemory<byte>> _keys = new(
        StringComparer.Ordinal
    );

    /// <summary>Creates a key ring with one key, which becomes the current key.</summary>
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
/// <para>The key ID, content type, content encoding and message ID are authenticated, so changing
/// them makes decryption fail. Exchange and routing key are not, so dead-lettered messages still
/// decrypt.</para>
/// <para>Add this transform after compression: ciphertext does not compress.</para>
/// </remarks>
public sealed class AesGcmEncryption(IEncryptionKeyProvider keys) : IMessageTransform
{
    /// <summary>Header that names the algorithm.</summary>
    public const string AlgorithmHeader = "x-encryption";

    /// <summary>Header that names the key.</summary>
    public const string KeyIdHeader = "x-encryption-key-id";

    /// <summary>Value of <see cref="AlgorithmHeader"/>.</summary>
    public const string Algorithm = "aes-256-gcm";

    private const int NonceSize = 12;
    private const int TagSize = 16;

    private readonly IEncryptionKeyProvider _keys = keys
        ?? throw new ArgumentNullException(nameof(keys));

    /// <summary>Creates the transform with a single key.</summary>
    public AesGcmEncryption(string keyId, ReadOnlyMemory<byte> key)
        : this(new StaticKeyRing(keyId, key)) { }

    /// <summary>
    /// Fail on messages that are not encrypted. Default true, so a plaintext message can't be
    /// mistaken for a verified one.
    /// </summary>
    public bool RequireEncryption { get; init; } = true;

    /// <inheritdoc/>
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
        Properties p = context.Properties;
        RefuseNewlines(keyId, p);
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
            AssociatedData(keyId, p)
        );
        return output;
    }

    /// <inheritdoc/>
    public async ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        Properties p = context.Properties;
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
                AssociatedData(keyId, p)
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

    private static byte[] AssociatedData(string keyId, Properties p) =>
        Encoding.UTF8.GetBytes(
            $"{Algorithm}\n{keyId}\n{p.ContentType}\n{p.ContentEncoding}\n{p.MessageId}"
        );

    // Fields are joined with newlines, so a newline in one would let two property sets collide
    private static void RefuseNewlines(string keyId, Properties p)
    {
        foreach (
            (string name, string? value) in (ReadOnlySpan<(string, string?)>)
                [
                    ("Key ID", keyId),
                    (nameof(p.ContentType), p.ContentType),
                    (nameof(p.ContentEncoding), p.ContentEncoding),
                    (nameof(p.MessageId), p.MessageId),
                ]
        )
        {
            if (value?.Contains('\n', StringComparison.Ordinal) == true)
                throw new ArgumentException($"{name} contains a newline, which encryption refuses");
        }
    }
}
