using System.Text;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class PublishTests
{
    [Fact]
    public async Task PublishAsync_is_persistent_unless_the_delivery_mode_is_set()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await queue.PublishAsync("default", cancellationToken: Wait.Ct);
        await queue.PublishAsync("transient", new Properties { DeliveryMode = 1 }, Wait.Ct);
        await queue.PublishAndForgetAsync("forget", cancellationToken: Wait.Ct);
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));

        Assert.Equal(
            (byte)2,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
        Assert.Equal(
            (byte)1,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
        Assert.Equal(
            (byte)2,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
    }

    [Fact]
    public async Task PublishAsync_does_not_change_the_callers_properties()
    {
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        var headers = new Dictionary<string, object?> { ["app"] = "test" };
        var props = new Properties { MessageId = "m1", Headers = headers };

        await queue.PublishAsync(new Order(1, "Ada"), props, Wait.Ct);

        Assert.Null(props.ContentType);
        Assert.Null(props.DeliveryMode);
        Assert.Same(headers, props.Headers);
        Assert.Equal(["app"], headers.Keys);
        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("m1", message.Properties.MessageId);
        Assert.Equal("test", message.Properties.Headers!["app"]);
        Assert.Equal(new Order(1, "Ada"), message.Parse<Order>());
    }

    [Fact]
    public async Task Strings_bytes_and_objects_round_trip_with_their_content_type()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await queue.PublishAsync("text ✓", cancellationToken: Wait.Ct);
        await queue.PublishAsync(new byte[] { 0, 1, 255 }, cancellationToken: Wait.Ct);
        await queue.PublishAsync(new Order(42, "Grace"), cancellationToken: Wait.Ct);
        await queue.PublishAsync(
            "<x/>",
            new Properties { ContentType = "application/xml" },
            Wait.Ct
        );

        var text = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("text/plain", text.Properties.ContentType);
        Assert.Equal("text ✓", text.Parse<string>());
        var bytes = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Null(bytes.Properties.ContentType);
        Assert.Equal(new byte[] { 0, 1, 255 }, bytes.Body.ToArray());
        var json = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("application/json", json.Properties.ContentType);
        Assert.Equal("""{"orderId":42,"customerName":"Grace"}""", json.BodyString);
        Assert.Equal(new Order(42, "Grace"), json.Parse<Order>());
        Assert.Equal(
            "application/xml",
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.ContentType
        );
    }

    [Fact]
    public async Task Publishing_an_object_with_an_unknown_content_type_throws()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            queue.PublishAsync(
                new Order(1, "x"),
                new Properties { ContentType = "application/x-unknown" },
                Wait.Ct
            )
        );
    }

    [Fact]
    public async Task PublishAndForgetAsync_then_WaitForConfirmsAsync_confirms_every_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        for (int i = 0; i < 500; i++)
            await queue.PublishAndForgetAsync(i, cancellationToken: Wait.Ct);

        Assert.True(await Wait.For(client.WaitForConfirmsAsync(Wait.Ct)));
        Assert.Equal(500u, await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task Many_concurrent_PublishAsync_calls_are_all_confirmed()
    {
        const int Tasks = 32;
        const int PerTask = 313;
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        byte[] body = Encoding.UTF8.GetBytes("payload");

        var publishers = Enumerable
            .Range(0, Tasks)
            .Select(_ =>
                Task.Run(
                    async () =>
                    {
                        for (int i = 0; i < PerTask; i++)
                            await queue.PublishAsync(body, cancellationToken: Wait.Ct);
                    },
                    Wait.Ct
                )
            );
        await Task.WhenAll(publishers).WaitAsync(TimeSpan.FromSeconds(30), Wait.Ct);

        Assert.Equal((uint)(Tasks * PerTask), await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task A_nacked_publish_throws_PublishNackedException()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            options: new QueueOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-max-length"] = 1,
                    ["x-overflow"] = "reject-publish",
                },
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("fits", cancellationToken: Wait.Ct);
        await Assert.ThrowsAsync<PublishNackedException>(() =>
            Wait.For(queue.PublishAsync("overflow", cancellationToken: Wait.Ct))
        );

        await queue.PublishAndForgetAsync("overflow", cancellationToken: Wait.Ct);
        Assert.False(await Wait.For(client.WaitForConfirmsAsync(Wait.Ct)));
        Assert.Equal(1u, await queue.PurgeAsync(Wait.Ct));
        await queue.PublishAsync("fits again", cancellationToken: Wait.Ct);
    }

    [Fact]
    public async Task Publishing_to_a_missing_exchange_throws_and_the_next_publish_works()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(
                client.PublishAsync("lost", Broker.Name("missing"), "", cancellationToken: Wait.Ct)
            )
        );
        Assert.Equal(404, error.ReplyCode);

        await queue.PublishAsync("next", cancellationToken: Wait.Ct);
        Assert.Equal("next", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task WaitForConfirmsAsync_throws_when_unconfirmed_messages_are_lost()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();

        await client.PublishAndForgetAsync(
            "lost",
            names.Exchange("missing"),
            "k",
            cancellationToken: Wait.Ct
        );

        await Task.Delay(300, Wait.Ct); // Let the broker's 404 close the channel first
        var queue = await client.TempQueueAsync();
        await queue.PublishAndForgetAsync("next", cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            client.WaitForConfirmsAsync(Wait.Ct)
        );
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_throws_when_the_channel_closed_with_an_unreported_nack()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            options: new QueueOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-max-length"] = 1,
                    ["x-overflow"] = "reject-publish",
                },
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAndForgetAsync("fits", cancellationToken: Wait.Ct);
        await queue.PublishAndForgetAsync("overflow", cancellationToken: Wait.Ct);
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(
                client.PublishAsync("lost", Broker.Name("missing"), "", cancellationToken: Wait.Ct)
            )
        );

        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            client.WaitForConfirmsAsync(Wait.Ct)
        );
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));
    }
}
