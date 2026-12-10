using System;
using System.Buffers;
using System.Buffers.Binary;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>Writes complete frames into an <see cref="IBufferWriter{T}"/>.</summary>
internal static class FrameWriter
{
    /// <summary>
    /// Reserves a method frame. Write the payload after the class and method IDs, then call Finish.
    /// </summary>
    public static Span<byte> BeginMethod(
        IBufferWriter<byte> output,
        ushort channel,
        uint method,
        int argsSize
    ) => BeginMethod(output.GetSpan(FrameType.Overhead + 4 + argsSize), channel, method, argsSize);

    /// <summary>
    /// Writes a method frame at the start of <paramref name="span"/> and returns the part for the
    /// arguments. The caller advances the output.
    /// </summary>
    public static Span<byte> BeginMethod(Span<byte> span, ushort channel, uint method, int argsSize)
    {
        int payload = 4 + argsSize;
        span[0] = FrameType.Method;
        BinaryPrimitives.WriteUInt16BigEndian(span[1..], channel);
        BinaryPrimitives.WriteUInt32BigEndian(span[3..], (uint)payload);
        BinaryPrimitives.WriteUInt32BigEndian(span[7..], method);
        span[FrameType.HeaderSize + payload] = FrameType.End;
        return span.Slice(11, argsSize);
    }

    public static void Finish(IBufferWriter<byte> output, int argsSize) =>
        output.Advance(FrameType.Overhead + 4 + argsSize);

    /// <summary>
    /// Writes a method frame with no arguments, or only fixed-size ones written by the caller.
    /// </summary>
    public static void WriteMethod(IBufferWriter<byte> output, ushort channel, uint method)
    {
        BeginMethod(output, channel, method, 0);
        Finish(output, 0);
    }

    /// <summary>
    /// Writes a content header frame at the start of <paramref name="span"/>. The caller advances
    /// the output. <paramref name="propsSize"/> must come from
    /// <see cref="MessageProperties.EncodedSize"/>, or be 2 for null.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The properties no longer encode to <paramref name="propsSize"/> bytes.
    /// </exception>
    public static void WriteHeader(
        Span<byte> span,
        ushort channel,
        long bodySize,
        MessageProperties? properties,
        int propsSize
    )
    {
        int payload = 12 + propsSize;
        span[0] = FrameType.Header;
        BinaryPrimitives.WriteUInt16BigEndian(span[1..], channel);
        BinaryPrimitives.WriteUInt32BigEndian(span[3..], (uint)payload);
        BinaryPrimitives.WriteUInt16BigEndian(span[7..], 60);
        BinaryPrimitives.WriteUInt16BigEndian(span[9..], 0);
        BinaryPrimitives.WriteUInt64BigEndian(span[11..], (ulong)bodySize);
        if (properties is null)
        {
            BinaryPrimitives.WriteUInt16BigEndian(span[19..], 0);
        }
        else
        {
            var writer = new WireWriter(span.Slice(19, propsSize));
            properties.Encode(ref writer);
            if (writer.Position != propsSize)
                throw new InvalidOperationException(
                    "The properties were changed while the message was published"
                );
        }
        span[FrameType.HeaderSize + payload] = FrameType.End;
    }

    /// <summary>
    /// Writes the body as one or more body frames, each at most <paramref name="frameMax"/> bytes.
    /// </summary>
    public static void WriteBody(
        IBufferWriter<byte> output,
        ushort channel,
        ReadOnlySpan<byte> body,
        int frameMax
    )
    {
        int maxChunk = frameMax - FrameType.Overhead;
        while (!body.IsEmpty)
        {
            int chunk = Math.Min(body.Length, maxChunk);
            Span<byte> span = output.GetSpan(FrameType.Overhead + chunk);
            span[0] = FrameType.Body;
            BinaryPrimitives.WriteUInt16BigEndian(span[1..], channel);
            BinaryPrimitives.WriteUInt32BigEndian(span[3..], (uint)chunk);
            body[..chunk].CopyTo(span[FrameType.HeaderSize..]);
            span[FrameType.HeaderSize + chunk] = FrameType.End;
            output.Advance(FrameType.Overhead + chunk);
            body = body[chunk..];
        }
    }

    public static void WriteHeartbeat(IBufferWriter<byte> output)
    {
        Span<byte> span = output.GetSpan(FrameType.Overhead);
        span[0] = FrameType.Heartbeat;
        span[1..7].Clear();
        span[7] = FrameType.End;
        output.Advance(FrameType.Overhead);
    }
}
