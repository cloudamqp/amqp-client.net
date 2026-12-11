using System;
using System.IO;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>A transform that compresses and decompresses message bodies with gzip.</summary>
/// <remarks>
/// On publish, it compresses bodies with the content encoding <c>gzip</c>. With
/// <see cref="CompressAll"/>, it also compresses bodies without a content encoding, and sets
/// the content encoding to <c>gzip</c>. On consume, it decompresses bodies with the content
/// encoding <c>gzip</c>.
/// </remarks>
/// <example>
/// <code language="csharp">
/// var codecs = new MessageCodecs().AddTransform(new GzipTransform { CompressAll = true });
///
/// var clientOptions = new ClientOptions { Codecs = codecs };
/// await using var client = new AmqpClient("amqp://localhost", clientOptions);
/// </code>
/// </example>
public sealed class GzipTransform : IMessageTransform
{
    /// <summary>
    /// Compress every published body that has no content encoding, and set its content encoding
    /// to <c>gzip</c>.
    /// </summary>
    public bool CompressAll { get; init; }

    /// <summary>Compression level. Default <see cref="CompressionLevel.Fastest"/>.</summary>
    public CompressionLevel Level { get; init; } = CompressionLevel.Fastest;

    /// <summary>Largest decompressed body, in bytes. Default 128 MiB.</summary>
    /// <remarks>
    /// The limit stops decompression bombs. A body that decompresses to more fails with
    /// <see cref="MessageDecodeException"/>.
    /// </remarks>
    public long MaxDecompressedBytes { get; init; } = 128L * 1024 * 1024;

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is null.</exception>
    public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        MessageProperties p = context.Properties;
        if (p.ContentEncoding is null && CompressAll)
            p.ContentEncoding = "gzip";
        if (p.ContentEncoding != "gzip")
            return ValueTask.FromResult(body);
        var output = new MemoryStream(body.Length / 2 + 64);
        using (var gzip = new GZipStream(output, Level, leaveOpen: true))
            gzip.Write(body.Span);
        return ValueTask.FromResult<ReadOnlyMemory<byte>>(
            output.GetBuffer().AsMemory(0, (int)output.Length)
        );
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="context"/> is null.</exception>
    /// <exception cref="MessageDecodeException">
    /// The decompressed body is larger than <see cref="MaxDecompressedBytes"/>.
    /// </exception>
    public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(context);
        if (context.Properties.ContentEncoding != "gzip")
            return ValueTask.FromResult(body);
        using var input = MemoryMarshal.TryGetArray(body, out ArraySegment<byte> segment)
            ? new MemoryStream(segment.Array!, segment.Offset, segment.Count, writable: false)
            : new MemoryStream(body.ToArray(), writable: false);
        using var gzip = new GZipStream(input, CompressionMode.Decompress);
        var output = new MemoryStream(
            (int)Math.Min(Math.Min(body.Length * 4L, MaxDecompressedBytes), Array.MaxLength)
        );
        byte[] buffer = new byte[81_920];
        int read;
        while ((read = gzip.Read(buffer)) > 0)
        {
            if (output.Length + read > MaxDecompressedBytes)
                throw new MessageDecodeException(
                    $"Decompressed body is larger than {MaxDecompressedBytes} bytes"
                );
            output.Write(buffer, 0, read);
        }
        return ValueTask.FromResult<ReadOnlyMemory<byte>>(
            output.GetBuffer().AsMemory(0, (int)output.Length)
        );
    }
}
