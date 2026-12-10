using System;
using System.IO;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>
/// Gzip compression. Compresses bodies published with content encoding <c>gzip</c>, or every body
/// when <see cref="CompressAll"/> is set. Decompresses bodies with content encoding <c>gzip</c>.
/// </summary>
public sealed class GzipTransform : IMessageTransform
{
    /// <summary>Compress every published body and set its content encoding to gzip.</summary>
    public bool CompressAll { get; init; }

    /// <summary>Compression level.</summary>
    public CompressionLevel Level { get; init; } = CompressionLevel.Fastest;

    /// <summary>Largest body to decompress, to stop decompression bombs. Default 128 MiB.</summary>
    public long MaxDecompressedBytes { get; init; } = 128L * 1024 * 1024;

    /// <inheritdoc/>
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
