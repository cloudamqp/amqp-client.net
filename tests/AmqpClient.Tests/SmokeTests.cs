using System.Text;
using Xunit;

namespace CloudAMQP.Amqp.Tests;

public class SmokeTests
{
    [Fact]
    public async Task Publish_get_and_consume_roundtrip()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var conn = await AmqpConnection.ConnectAsync(Broker.Uri, ct);
        var ch = await conn.OpenChannelAsync(ct);
        var q = await ch.QueueDeclareAsync(
            "",
            durable: false,
            exclusive: true,
            autoDelete: true,
            cancellationToken: ct
        );
        await ch.BasicPublishConfirmAsync(
            "hello"u8.ToArray(),
            "",
            q.QueueName,
            cancellationToken: ct
        );
        var msg = await ch.BasicGetAsync(q.QueueName, noAck: true, ct);
        Assert.Equal("hello", msg!.BodyString);
        var consumer = await ch.BasicConsumeAsync(q.QueueName, noAck: false, cancellationToken: ct);
        await ch.BasicPublishAsync(
            Encoding.UTF8.GetBytes("world"),
            "",
            q.QueueName,
            cancellationToken: ct
        );
        var delivered = await consumer.Reader.ReadAsync(ct);
        Assert.Equal("world", delivered.BodyString);
        await delivered.AckAsync(ct);
        await consumer.CancelAsync(ct);
        await ch.CloseAsync(cancellationToken: ct);
    }
}
