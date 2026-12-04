#pragma warning disable xUnit1051 // Reproduction tests: delays and helper calls use their own time limits
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

public class ReproTests3
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_nack_is_not_lost_when_an_earlier_wait_was_abandoned()
    {
        await using var proxy = new TcpProxy();
        await using AmqpConnection conn = await AmqpConnection.ConnectAsync(proxy.Uri(), Ct);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        QueueDeclareResult q = await ch.QueueDeclareAsync(
            "",
            durable: false,
            exclusive: true,
            arguments: new Dictionary<string, object?>
            {
                ["x-max-length"] = 1,
                ["x-overflow"] = "reject-publish",
            },
            cancellationToken: Ct
        );
        await ch.ConfirmSelectAsync(Ct);
        proxy.Freeze();
        await ch.BasicPublishAsync("fits"u8.ToArray(), "", q.QueueName, cancellationToken: Ct);
        await ch.BasicPublishAsync("nacked"u8.ToArray(), "", q.QueueName, cancellationToken: Ct);
        // A caller that timed out and went away before the nack arrived
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ch.WaitForConfirmsAsync(new CancellationToken(canceled: true))
        );
        proxy.Unfreeze();
        Assert.False(await ch.WaitForConfirmsAsync(Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Channel_and_connection_work_after_a_publish_with_an_unencodable_decimal(
        bool confirmMode
    )
    {
        await using AmqpConnection conn = await AmqpConnection.ConnectAsync(Broker.Uri, Ct);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        if (confirmMode)
            await ch.ConfirmSelectAsync(Ct);
        QueueDeclareResult q = await ch.QueueDeclareAsync(
            "",
            durable: false,
            exclusive: true,
            autoDelete: false,
            cancellationToken: Ct
        );
        var props = new Properties
        {
            Headers = new Dictionary<string, object?> { ["d"] = decimal.MaxValue },
        };
        Exception? first = await Record.ExceptionAsync(async () =>
            await ch.BasicPublishAsync(
                "x"u8.ToArray(),
                "",
                q.QueueName,
                props,
                cancellationToken: Ct
            )
        );
        Assert.NotNull(first);
        Exception? second = await Record.ExceptionAsync(async () =>
        {
            await ch.BasicPublishAsync("ok"u8.ToArray(), "", q.QueueName, cancellationToken: Ct);
            await ch.QueueDeclareAsync(q.QueueName, passive: true, cancellationToken: Ct);
        });
        await Task.Delay(300, Ct);
        Assert.True(
            second is null && !conn.IsClosed && !ch.IsClosed,
            $"first threw {first.GetType().Name}; afterwards: connection closed={conn.IsClosed}, "
                + $"channel closed={ch.IsClosed}, next call threw {second?.GetType().Name}: {second?.Message}"
        );
    }
}
