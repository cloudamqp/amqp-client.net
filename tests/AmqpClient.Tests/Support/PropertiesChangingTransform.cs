namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>Leaves the body as it is and changes the properties on encode.</summary>
internal sealed class PropertiesChangingTransform(Action<MessageProperties> change)
    : IMessageTransform
{
    public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    )
    {
        change(context.Properties);
        return ValueTask.FromResult(body);
    }

    public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(body);
}
