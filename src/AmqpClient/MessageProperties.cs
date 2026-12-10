using System;
using System.Collections.Generic;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>AMQP basic message properties. All are optional.</summary>
public sealed record MessageProperties
{
    /// <summary>MIME type of the body, for example <c>application/json</c>.</summary>
    public string? ContentType { get; set; }

    /// <summary>Encoding of the body, for example <c>gzip</c>.</summary>
    public string? ContentEncoding { get; set; }

    /// <summary>
    /// Application headers. Null on a received message if the client could not decode them.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The client cannot decode headers whose tables and arrays are nested more than 32 levels
    /// deep. <see cref="Message.PropertiesError"/> then has the reason. A publish with headers that
    /// are nested deeper than that throws <see cref="ArgumentException"/>.
    /// </para>
    /// <para>
    /// On a received message, a long string is a <see cref="string"/>, a byte array a
    /// <c>byte[]</c>, a table a <c>Dictionary&lt;string, object?&gt;</c>, an array an
    /// <c>object?[]</c>, a timestamp a <see cref="DateTimeOffset"/>, and a number has the .NET type
    /// of its width and sign, for example <see cref="int"/> or <see cref="long"/>. A publish with a
    /// value of a type that has no AMQP field type, for example <see cref="ulong"/> or
    /// <see cref="Guid"/>, throws <see cref="NotSupportedException"/>. The README has the full
    /// table in "Header and argument values".
    /// </para>
    /// </remarks>
    public IDictionary<string, object?>? Headers { get; set; }

    /// <summary>1 for transient, 2 for persistent.</summary>
    public byte? DeliveryMode { get; set; }

    /// <summary>Message priority, 0 to 255.</summary>
    public byte? Priority { get; set; }

    /// <summary>Correlation ID, often used to match RPC replies to requests.</summary>
    public string? CorrelationId { get; set; }

    /// <summary>Queue to send replies to.</summary>
    public string? ReplyTo { get; set; }

    /// <summary>Message TTL in milliseconds, as a string.</summary>
    public string? Expiration { get; set; }

    /// <summary>Application message ID.</summary>
    public string? MessageId { get; set; }

    /// <summary>Message timestamp, with second precision on the wire.</summary>
    /// <remarks>
    /// A received value outside the range of <see cref="DateTimeOffset"/>, for example a timestamp
    /// in milliseconds, becomes the nearest value in that range.
    /// </remarks>
    public DateTimeOffset? Timestamp { get; set; }

    /// <summary>Message type name.</summary>
    public string? Type { get; set; }

    /// <summary>User ID. The broker validates it against the connection user.</summary>
    public string? UserId { get; set; }

    /// <summary>Application ID.</summary>
    public string? AppId { get; set; }

    /// <summary>True if <see cref="DeliveryMode"/> is 2.</summary>
    public bool Persistent
    {
        get => DeliveryMode == 2;
        set => DeliveryMode = value ? (byte)2 : (byte)1;
    }

    private const ushort ContentTypeFlag = 1 << 15;
    private const ushort ContentEncodingFlag = 1 << 14;
    private const ushort HeadersFlag = 1 << 13;
    private const ushort DeliveryModeFlag = 1 << 12;
    private const ushort PriorityFlag = 1 << 11;
    private const ushort CorrelationIdFlag = 1 << 10;
    private const ushort ReplyToFlag = 1 << 9;
    private const ushort ExpirationFlag = 1 << 8;
    private const ushort MessageIdFlag = 1 << 7;
    private const ushort TimestampFlag = 1 << 6;
    private const ushort TypeFlag = 1 << 5;
    private const ushort UserIdFlag = 1 << 4;
    private const ushort AppIdFlag = 1 << 3;

    /// <summary>Encoded size of flags plus property values.</summary>
    internal int EncodedSize()
    {
        int size = 2;
        if (ContentType is not null)
            size += WireWriter.ShortStringSize(ContentType, nameof(ContentType));
        if (ContentEncoding is not null)
            size += WireWriter.ShortStringSize(ContentEncoding, nameof(ContentEncoding));
        if (Headers is not null)
            size += FieldTable.Size(ReadOnlyHeaders());
        if (DeliveryMode is not null)
            size += 1;
        if (Priority is not null)
            size += 1;
        if (CorrelationId is not null)
            size += WireWriter.ShortStringSize(CorrelationId, nameof(CorrelationId));
        if (ReplyTo is not null)
            size += WireWriter.ShortStringSize(ReplyTo, nameof(ReplyTo));
        if (Expiration is not null)
            size += WireWriter.ShortStringSize(Expiration, nameof(Expiration));
        if (MessageId is not null)
            size += WireWriter.ShortStringSize(MessageId, nameof(MessageId));
        if (Timestamp is not null)
            size += 8;
        if (Type is not null)
            size += WireWriter.ShortStringSize(Type, nameof(Type));
        if (UserId is not null)
            size += WireWriter.ShortStringSize(UserId, nameof(UserId));
        if (AppId is not null)
            size += WireWriter.ShortStringSize(AppId, nameof(AppId));
        return size;
    }

    internal void Encode(ref WireWriter writer)
    {
        ushort flags = 0;
        if (ContentType is not null)
            flags |= ContentTypeFlag;
        if (ContentEncoding is not null)
            flags |= ContentEncodingFlag;
        if (Headers is not null)
            flags |= HeadersFlag;
        if (DeliveryMode is not null)
            flags |= DeliveryModeFlag;
        if (Priority is not null)
            flags |= PriorityFlag;
        if (CorrelationId is not null)
            flags |= CorrelationIdFlag;
        if (ReplyTo is not null)
            flags |= ReplyToFlag;
        if (Expiration is not null)
            flags |= ExpirationFlag;
        if (MessageId is not null)
            flags |= MessageIdFlag;
        if (Timestamp is not null)
            flags |= TimestampFlag;
        if (Type is not null)
            flags |= TypeFlag;
        if (UserId is not null)
            flags |= UserIdFlag;
        if (AppId is not null)
            flags |= AppIdFlag;
        writer.WriteUInt16(flags);
        if (ContentType is not null)
            writer.WriteShortString(ContentType);
        if (ContentEncoding is not null)
            writer.WriteShortString(ContentEncoding);
        if (Headers is not null)
            writer.WriteTable(ReadOnlyHeaders());
        if (DeliveryMode is { } deliveryMode)
            writer.WriteUInt8(deliveryMode);
        if (Priority is { } priority)
            writer.WriteUInt8(priority);
        if (CorrelationId is not null)
            writer.WriteShortString(CorrelationId);
        if (ReplyTo is not null)
            writer.WriteShortString(ReplyTo);
        if (Expiration is not null)
            writer.WriteShortString(Expiration);
        if (MessageId is not null)
            writer.WriteShortString(MessageId);
        if (Timestamp is { } timestamp)
            writer.WriteInt64(timestamp.ToUnixTimeSeconds());
        if (Type is not null)
            writer.WriteShortString(Type);
        if (UserId is not null)
            writer.WriteShortString(UserId);
        if (AppId is not null)
            writer.WriteShortString(AppId);
    }

    /// <summary>
    /// Decodes flags and property values. A headers table that cannot be decoded is skipped:
    /// <see cref="Headers"/> stays null and <paramref name="headersError"/> has the reason.
    /// </summary>
    internal static MessageProperties Decode(ref WireReader reader, out Exception? headersError)
    {
        headersError = null;
        ushort flags = reader.ReadUInt16();
        if (flags == 0)
            return new MessageProperties();
        var p = new MessageProperties();
        if ((flags & ContentTypeFlag) != 0)
            p.ContentType = reader.ReadShortString();
        if ((flags & ContentEncodingFlag) != 0)
            p.ContentEncoding = reader.ReadShortString();
        if ((flags & HeadersFlag) != 0)
        {
            ReadOnlySpan<byte> table = reader.ReadBytes(checked((int)reader.ReadUInt32()));
            try
            {
                p.Headers = FieldTable.Read(table);
            }
#pragma warning disable CA1031 // The table length is known, so the other properties still decode
            catch (Exception e)
#pragma warning restore CA1031
            {
                headersError = e;
            }
        }
        if ((flags & DeliveryModeFlag) != 0)
            p.DeliveryMode = reader.ReadUInt8();
        if ((flags & PriorityFlag) != 0)
            p.Priority = reader.ReadUInt8();
        if ((flags & CorrelationIdFlag) != 0)
            p.CorrelationId = reader.ReadShortString();
        if ((flags & ReplyToFlag) != 0)
            p.ReplyTo = reader.ReadShortString();
        if ((flags & ExpirationFlag) != 0)
            p.Expiration = reader.ReadShortString();
        if ((flags & MessageIdFlag) != 0)
            p.MessageId = reader.ReadShortString();
        if ((flags & TimestampFlag) != 0)
            p.Timestamp = reader.ReadTimestamp();
        if ((flags & TypeFlag) != 0)
            p.Type = reader.ReadShortString();
        if ((flags & UserIdFlag) != 0)
            p.UserId = reader.ReadShortString();
        if ((flags & AppIdFlag) != 0)
            p.AppId = reader.ReadShortString();
        return p;
    }

    private IReadOnlyDictionary<string, object?>? ReadOnlyHeaders() =>
        Headers as IReadOnlyDictionary<string, object?>
        ?? (Headers is null ? null : new Dictionary<string, object?>(Headers));
}
