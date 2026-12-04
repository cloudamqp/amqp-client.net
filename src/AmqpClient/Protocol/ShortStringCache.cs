using System;
using System.Text;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>
/// Remembers the last short string read and returns the same instance when the bytes repeat. Saves
/// one string allocation per field per delivery. Only used on the read loop.
/// </summary>
internal sealed class ShortStringCache
{
    private byte[] _bytes = [];
    private string _value = "";

    public string Read(ref WireReader reader)
    {
        int length = reader.ReadUInt8();
        if (length == 0)
            return "";
        ReadOnlySpan<byte> bytes = reader.ReadBytes(length);
        if (bytes.SequenceEqual(_bytes))
            return _value;
        _bytes = bytes.ToArray();
        _value = Encoding.UTF8.GetString(bytes);
        return _value;
    }
}
