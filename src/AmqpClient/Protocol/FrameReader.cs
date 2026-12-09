using System;
using System.Buffers;
using System.Buffers.Binary;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>Splits a byte sequence into frames.</summary>
internal static class FrameReader
{
    /// <summary>
    /// Tries to read one frame from the start of <paramref name="buffer"/>. On success,
    /// <paramref name="payload"/> is the frame payload and <paramref name="buffer"/> is advanced
    /// past the frame.
    /// </summary>
    public static bool TryRead(
        ref ReadOnlySequence<byte> buffer,
        uint frameMax,
        out byte type,
        out ushort channel,
        out ReadOnlySequence<byte> payload
    )
    {
        type = 0;
        channel = 0;
        payload = default;
        if (buffer.Length < FrameType.Overhead)
            return false;

        Span<byte> header = stackalloc byte[FrameType.HeaderSize];
        buffer.Slice(0, FrameType.HeaderSize).CopyTo(header);
        uint size = BinaryPrimitives.ReadUInt32BigEndian(header[3..]);
        if (frameMax > 0 && (long)size + FrameType.Overhead > frameMax)
            throw new AmqpProtocolException($"Frame size {size} exceeds frame_max {frameMax}")
            {
                ReplyCode = 501,
            };
        long total = FrameType.Overhead + (long)size;
        if (buffer.Length < total)
            return false;

        if (buffer.Slice(FrameType.HeaderSize + size, 1).FirstSpan[0] != FrameType.End)
            throw new AmqpProtocolException($"Missing frame end byte, frame type {header[0]}")
            {
                ReplyCode = 501,
            };
        type = header[0];
        channel = BinaryPrimitives.ReadUInt16BigEndian(header[1..]);
        payload = buffer.Slice(FrameType.HeaderSize, size);
        buffer = buffer.Slice(total);
        return true;
    }
}
