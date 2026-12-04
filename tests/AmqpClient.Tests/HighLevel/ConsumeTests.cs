using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class ConsumeTests
{
    private static async Task<uint> ReadyAsync(AmqpQueue queue) =>
        (uint)(await Mgmt.QueueAsync(queue.Name))!.Value.GetProperty("messages_ready").GetInt32();

    [Fact]
    public async Task ConsumeAsync_reads_messages_that_are_acked_manually()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        var bodies = new List<string>();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            Assert.False(message.NoAck);
            bodies.Add(message.BodyString);
            await message.AckAsync(Wait.Ct);
            if (bodies.Count == 3)
                break;
        }

        Assert.Equal(["m0", "m1", "m2"], bodies);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Breaking_out_of_ConsumeAsync_requeues_unacked_messages()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message message in queue.ConsumeAsync(prefetch: 10, timeout.Token))
        {
            Assert.Equal("m0", message.BodyString);
            break;
        }

        var consumers = (await Mgmt.QueueAsync(queue.Name))!
            .Value.GetProperty("consumers")
            .GetInt32();
        Assert.Equal(0, consumers);
        await Wait.UntilAsync(async () => await ReadyAsync(queue) == 3, "three requeued messages");
        var first = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("m0", first.BodyString);
        Assert.True(first.Redelivered);
    }

    [Fact]
    public async Task Cancelling_the_token_ends_ConsumeAsync()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        cts.CancelAfter(200);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (Message _ in queue.ConsumeAsync(cancellationToken: cts.Token)) { }
        });
        var consumers = (await Mgmt.QueueAsync(queue.Name))!
            .Value.GetProperty("consumers")
            .GetInt32();
        Assert.Equal(0, consumers);
    }

    [Fact]
    public async Task ConsumeAsync_throws_when_the_broker_cancels_the_consumer()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("consume-deleted"),
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var received = new List<string>();
        var error = await Record.ExceptionAsync(async () =>
        {
            await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
            {
                received.Add(message.BodyString);
                await message.AckAsync(Wait.Ct);
                await Mgmt.DeleteQueueAsync(queue.Name);
            }
        });

        Assert.Equal(["one"], received);
        Assert.IsType<ConsumerCancelledException>(error);
    }

    [Fact]
    public async Task GetAsync_with_noAck_removes_the_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;

        Assert.Equal("one", message.BodyString);
        Assert.True(message.NoAck);
        Assert.Equal(1u, message.MessageCount);
        Assert.Equal("two", (await client.GetAsync(queue.Name, noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Settling_a_message_fetched_with_noAck_does_nothing()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        await message.AckAsync(Wait.Ct);
        await message.RejectAsync(requeue: true, Wait.Ct);

        Assert.Equal("two", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task GetAsync_drops_a_message_with_undecodable_properties()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await RawPublisher.PublishAsync(
            queue.Name,
            RawPublisher.HeadersFlag,
            RawPublisher.UndecodableHeaders,
            "bad"u8.ToArray(),
            Wait.Ct
        );
        await queue.PublishAsync("good", cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            queue.GetAsync(cancellationToken: Wait.Ct)
        );

        Assert.Equal("good", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task GetAsync_without_noAck_needs_a_settle()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        var first = (await queue.GetAsync(cancellationToken: Wait.Ct))!;
        Assert.False(first.Redelivered);
        Assert.Null(await queue.GetAsync(cancellationToken: Wait.Ct));
        await first.RejectAsync(requeue: true, Wait.Ct);

        var second = (await queue.GetAsync(cancellationToken: Wait.Ct))!;
        Assert.Equal("one", second.BodyString);
        Assert.True(second.Redelivered);
        await second.AckAsync(Wait.Ct);
        Assert.Null(await queue.GetAsync(cancellationToken: Wait.Ct));
        await Wait.UntilAsync(
            async () =>
                await ReadyAsync(queue) == 0
                && (await Mgmt.QueueAsync(queue.Name))!
                    .Value.GetProperty("messages_unacknowledged")
                    .GetInt32() == 0,
            "an empty queue"
        );
    }
}
