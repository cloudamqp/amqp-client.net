using System.Buffers.Binary;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class ConsumeTests : LowLevelTest
{
    [Fact]
    public async Task Prefilled_queue_with_prefetch_1_delivers_every_message()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 1000);
        await ch.BasicQosAsync(1, cancellationToken: Ct);

        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);

        for (int i = 0; i < 1000; i++)
        {
            Message msg = await consumer.Reader.ReadAsync(Ct);
            Assert.Equal(i, BitConverter.ToInt32(msg.Body.Span));
            Assert.Equal(consumer.ConsumerTag, msg.ConsumerTag);
            await msg.AckAsync(Ct);
        }
    }

    [Fact]
    public async Task Prefetch_limits_unacked_deliveries()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 20);
        await ch.BasicQosAsync(5, cancellationToken: Ct);

        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        var held = new List<Message>();
        for (int i = 0; i < 5; i++)
            held.Add(await consumer.Reader.ReadAsync(Ct));
        await Task.Delay(300, Ct);

        Assert.False(consumer.Reader.TryRead(out _));
        await held[0].AckAsync(Ct);
        Message next = await consumer.Reader.ReadAsync(Ct);
        Assert.Equal(5, BitConverter.ToInt32(next.Body.Span));
        await Task.Delay(200, Ct);
        Assert.False(consumer.Reader.TryRead(out _));
    }

    [Fact]
    public async Task Reject_with_requeue_redelivers_with_the_redelivered_flag()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 1);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);

        Message first = await consumer.Reader.ReadAsync(Ct);
        Assert.False(first.Redelivered);
        await first.RejectAsync(requeue: true, Ct);
        Assert.True(first.IsSettled);
        Message second = await consumer.Reader.ReadAsync(Ct);

        Assert.True(second.Redelivered);
        Assert.True(second.DeliveryTag > first.DeliveryTag);
        await second.NackAsync(requeue: true, Ct);
        Message third = await consumer.Reader.ReadAsync(Ct);
        Assert.True(third.Redelivered);
        await third.AckAsync(Ct);
        await third.AckAsync(Ct);
        await third.RejectAsync(cancellationToken: Ct);
        Assert.False(ch.IsClosed);
    }

    [Fact]
    public async Task Nack_and_reject_without_requeue_drop_the_message()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 2);

        await (await ch.BasicGetAsync(queue, cancellationToken: Ct))!.NackAsync(
            cancellationToken: Ct
        );
        await (await ch.BasicGetAsync(queue, cancellationToken: Ct))!.RejectAsync(
            cancellationToken: Ct
        );

        Assert.Null(await ch.BasicGetAsync(queue, cancellationToken: Ct));
        await ch.BasicRecoverAsync(cancellationToken: Ct);
        Assert.Null(await ch.BasicGetAsync(queue, cancellationToken: Ct));
    }

    [Fact]
    public async Task Multiple_ack_settles_every_earlier_delivery()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 10);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        Message last = null!;
        for (int i = 0; i < 10; i++)
            last = await consumer.Reader.ReadAsync(Ct);

        await ch.BasicAckAsync(last.DeliveryTag, multiple: true, Ct);
        await consumer.CancelAsync(Ct);
        await ch.BasicRecoverAsync(cancellationToken: Ct);

        Assert.Equal(0u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task No_ack_consumer_receives_and_ack_calls_do_nothing()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 3);

        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );
        for (int i = 0; i < 3; i++)
        {
            Message msg = await consumer.Reader.ReadAsync(Ct);
            Assert.True(msg.NoAck);
            await msg.AckAsync(Ct);
            await msg.RejectAsync(true, Ct);
        }
        await consumer.CancelAsync(Ct);

        Assert.False(ch.IsClosed);
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task BasicCancelAsync_ends_ReadAllAsync_and_completes_the_consumer()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 3);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            consumerTag: "my-tag",
            cancellationToken: Ct
        );
        Assert.Equal("my-tag", consumer.ConsumerTag);
        int read = 0;
        Task reading = Task.Run(
            async () =>
            {
                await foreach (Message msg in consumer.ReadAllAsync(Ct))
                {
                    await msg.AckAsync(Ct);
                    if (++read == 3)
                        await ch.BasicCancelAsync(consumer.ConsumerTag, Ct);
                }
            },
            Ct
        );

        await Within(reading);

        Assert.Equal(3, read);
        await Within(consumer.Completion);
        Assert.Equal(
            0u,
            (await ch.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)).ConsumerCount
        );
        await consumer.DisposeAsync();
    }

    [Fact]
    public async Task Deleting_the_queue_faults_the_consumer_with_ConsumerCancelledException()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);

        await other.QueueDeleteAsync(queue, cancellationToken: Ct);

        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(consumer.Completion));
        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
        await consumer.DisposeAsync();
    }

    [Fact]
    public async Task Multiple_consumers_on_one_channel_get_their_own_messages()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string q1 = await TempQueueAsync(ch);
        string q2 = await TempQueueAsync(ch);
        AmqpConsumer c1 = await ch.BasicConsumeAsync(q1, noAck: true, cancellationToken: Ct);
        AmqpConsumer c2 = await ch.BasicConsumeAsync(q2, noAck: true, cancellationToken: Ct);
        Assert.NotEqual(c1.ConsumerTag, c2.ConsumerTag);

        await PublishConfirmedAsync(ch, "", q1, "one"u8.ToArray());
        await PublishConfirmedAsync(ch, "", q2, "two"u8.ToArray());

        Message m1 = await c1.Reader.ReadAsync(Ct);
        Message m2 = await c2.Reader.ReadAsync(Ct);
        Assert.Equal(("one", c1.ConsumerTag), (m1.BodyString, m1.ConsumerTag));
        Assert.Equal(("two", c2.ConsumerTag), (m2.BodyString, m2.ConsumerTag));
        await c1.CancelAsync(Ct);
        await PublishConfirmedAsync(ch, "", q2, "three"u8.ToArray());
        Assert.Equal("three", (await c2.Reader.ReadAsync(Ct)).BodyString);
        await Within(c1.Completion);
        Assert.False(c2.Completion.IsCompleted);
    }

    [Fact]
    public async Task BasicGetAsync_returns_null_when_empty_and_the_remaining_count_otherwise()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);

        Assert.Null(await ch.BasicGetAsync(queue, cancellationToken: Ct));
        await FillAsync(ch, queue, 3);
        Message? msg = await ch.BasicGetAsync(queue, cancellationToken: Ct);

        Assert.NotNull(msg);
        Assert.Equal(2u, msg.MessageCount);
        Assert.Null(msg.ConsumerTag);
        Assert.Equal(queue, msg.RoutingKey);
        Assert.Equal("", msg.Exchange);
        await msg.AckAsync(Ct);
    }

    [Fact]
    public async Task Timestamp_in_milliseconds_from_another_publisher_is_clamped()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        byte[] milliseconds = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(milliseconds, 1_700_000_000_000);

        await RawPublisher.PublishAsync(
            queue,
            RawPublisher.TimestampFlag,
            milliseconds,
            "x"u8.ToArray(),
            Ct
        );
        Message msg = (await ch.BasicGetAsync(queue, noAck: true, Ct))!;

        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(253_402_300_799), msg.Properties.Timestamp);
        Assert.Null(msg.PropertiesError);
        Assert.False(ch.Connection.IsClosed, ch.Connection.CloseReason?.Message);
    }

    [Fact]
    public async Task Integer_header_with_type_tag_L_from_another_publisher_arrives_as_long()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        byte[] headers = [0, 0, 0, 11, 1, (byte)'n', (byte)'L', .. new byte[8]];
        BinaryPrimitives.WriteInt64BigEndian(headers.AsSpan(7), 1_700_000_000_000);

        await RawPublisher.PublishAsync(
            queue,
            RawPublisher.HeadersFlag,
            headers,
            "x"u8.ToArray(),
            Ct
        );
        Message msg = (await ch.BasicGetAsync(queue, noAck: true, Ct))!;

        Assert.Null(msg.PropertiesError);
        Assert.Equal(1_700_000_000_000L, Assert.Single(msg.Properties.Headers!).Value);
    }

    [Fact]
    public async Task Undecodable_properties_arrive_as_PropertiesError_and_keep_the_connection()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        for (int i = 0; i < 2; i++)
            await RawPublisher.PublishAsync(
                queue,
                RawPublisher.HeadersFlag | RawPublisher.DeliveryModeFlag,
                [.. RawPublisher.UndecodableHeaders, 2],
                "bad"u8.ToArray(),
                Ct
            );
        await PublishConfirmedAsync(
            ch,
            "",
            queue,
            "good"u8.ToArray(),
            new MessageProperties { MessageId = "m-1" }
        );

        Message got = (await ch.BasicGetAsync(queue, cancellationToken: Ct))!;
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        Message delivered = await consumer.Reader.ReadAsync(Ct);
        Message good = await consumer.Reader.ReadAsync(Ct);

        foreach (Message bad in (Message[])[got, delivered])
        {
            Assert.IsType<FormatException>(bad.PropertiesError?.InnerException);
            Assert.Equal(new MessageProperties { DeliveryMode = 2 }, bad.Properties);
            Assert.Equal("bad", bad.BodyString);
            await bad.RejectAsync(cancellationToken: Ct);
        }
        Assert.Null(good.PropertiesError);
        Assert.Equal("m-1", good.Properties.MessageId);
        await good.AckAsync(Ct);
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
        Assert.False(ch.Connection.IsClosed, ch.Connection.CloseReason?.Message);
    }

    [Fact]
    public async Task Properties_cut_off_outside_the_headers_arrive_empty_with_PropertiesError()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        byte[] deliver =
        [
            .. (byte[])[0, 60, 0, 60],
            .. RawPublisher.ShortString(consumer.ConsumerTag),
            .. new byte[9],
            .. RawPublisher.ShortString(""),
            .. RawPublisher.ShortString(queue),
        ];
        // Delivery mode 2, then a message ID that says 9 bytes and has 1
        byte[] header = [0, 60, 0, 0, .. new byte[8], 0x10, 0x80, 2, 9, (byte)'m'];

        // No broker sends this, so the frames go straight to the channel
        ch.HandleMethod(deliver);
        ch.HandleHeader(header);

        Assert.True(consumer.Reader.TryRead(out Message? msg));
        Assert.IsAssignableFrom<ArgumentException>(msg.PropertiesError?.InnerException);
        Assert.Equal(new MessageProperties(), msg.Properties);
    }

    [Fact]
    public async Task Deeply_nested_headers_from_another_publisher_arrive_as_PropertiesError()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);

        await RawPublisher.PublishAsync(
            queue,
            RawPublisher.HeadersFlag,
            RawPublisher.NestedHeaders(6000),
            "x"u8.ToArray(),
            Ct
        );
        Message msg = (await ch.BasicGetAsync(queue, noAck: true, Ct))!;

        Assert.IsType<FormatException>(msg.PropertiesError?.InnerException);
        Assert.Equal("x", msg.BodyString);
        Assert.False(ch.Connection.IsClosed, ch.Connection.CloseReason?.Message);
    }

    [Fact]
    public async Task BasicRecoverAsync_redelivers_unacked_messages()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 1);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        Message first = await consumer.Reader.ReadAsync(Ct);

        await ch.BasicRecoverAsync(requeue: true, Ct);

        Message again = await consumer.Reader.ReadAsync(Ct);
        Assert.True(again.Redelivered);
        Assert.Equal(first.Body.ToArray(), again.Body.ToArray());
        await again.AckAsync(Ct);
    }

    [Fact]
    public async Task Closing_the_channel_requeues_unacked_messages_and_faults_its_consumers()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel setup = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(setup);
        await FillAsync(setup, queue, 1);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        await consumer.Reader.ReadAsync(Ct);

        await Within(ch.CloseAsync(cancellationToken: Ct));

        await Assert.ThrowsAsync<ChannelClosedException>(() => Within(consumer.Completion));
        Message? back = await setup.BasicGetAsync(queue, true, Ct);
        Assert.True(back!.Redelivered);
    }

    [Fact]
    public async Task Closing_the_channel_drops_buffered_messages_that_need_an_ack()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel setup = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(setup);
        await FillAsync(setup, queue, 3);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        await BufferedAsync(consumer, 3);

        await Within(ch.CloseAsync(cancellationToken: Ct));

        Assert.False(consumer.Reader.TryRead(out _));
        await Assert.ThrowsAsync<ChannelClosedException>(() => Within(consumer.Completion));
        await Assert.ThrowsAsync<ChannelClosedException>(async () =>
            await consumer.Reader.WaitToReadAsync(Ct)
        );
        while (await MessageCountAsync(setup, queue) < 3)
            await Task.Delay(20, Ct);
    }

    [Fact]
    public async Task Closing_the_channel_keeps_the_buffered_messages_of_a_no_ack_consumer()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel setup = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(setup);
        await FillAsync(setup, queue, 3);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );
        await BufferedAsync(consumer, 3);

        await Within(ch.CloseAsync(cancellationToken: Ct));

        for (int i = 0; i < 3; i++)
        {
            Message msg = await consumer.Reader.ReadAsync(Ct);
            Assert.Equal(i, BitConverter.ToInt32(msg.Body.Span));
        }
        await Assert.ThrowsAsync<ChannelClosedException>(() => Within(consumer.Completion));
        Assert.Equal(0u, await MessageCountAsync(setup, queue));
    }

    [Fact]
    public async Task A_broker_cancel_keeps_the_buffered_messages_and_they_can_be_acked()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 3);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        await BufferedAsync(consumer, 3);
        AmqpConsumer empty = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);

        await other.QueueDeleteAsync(queue, cancellationToken: Ct);
        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(empty.Completion));

        for (int i = 0; i < 3; i++)
        {
            Message msg = await consumer.Reader.ReadAsync(Ct);
            Assert.Equal(i, BitConverter.ToInt32(msg.Body.Span));
            await msg.AckAsync(Ct);
        }
        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(consumer.Completion));
        await TempQueueAsync(ch);
        Assert.False(ch.IsClosed);
    }

    [Fact]
    public async Task Closing_the_channel_after_a_cancel_drops_the_buffered_messages()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel setup = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(setup);
        await FillAsync(setup, queue, 3);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        await BufferedAsync(consumer, 3);
        await consumer.CancelAsync(Ct);

        await Within(ch.CloseAsync(cancellationToken: Ct));

        Assert.False(consumer.Reader.TryRead(out _));
        await Within(consumer.Completion);
        while (await MessageCountAsync(setup, queue) < 3)
            await Task.Delay(20, Ct);
    }

    [Fact]
    public async Task Closing_the_connection_after_a_broker_cancel_drops_the_buffered_messages()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 3);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        await BufferedAsync(consumer, 3);
        AmqpConsumer empty = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);
        await other.QueueDeleteAsync(queue, cancellationToken: Ct);
        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(empty.Completion));

        await Within(conn.CloseAsync(cancellationToken: Ct));

        Assert.False(consumer.Reader.TryRead(out _));
        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(consumer.Completion));
    }

    private async Task BufferedAsync(AmqpConsumer consumer, int count)
    {
        while (consumer.Reader.Count < count)
            await Task.Delay(20, Ct);
    }

    [Fact]
    public async Task A_message_of_MaxMessageSize_arrives_and_a_larger_one_closes_the_connection()
    {
        AmqpConnection conn = await ConnectAsync(Options with { MaxMessageSize = 1000 });
        conn.CloseTimeout = TimeSpan.FromMinutes(1);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        await PublishConfirmedAsync(ch, "", queue, new byte[1000]);
        await PublishConfirmedAsync(ch, "", queue, new byte[1001]);

        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );

        Assert.Equal(1000, (await consumer.Reader.ReadAsync(Ct)).Body.Length);
        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Within(consumer.Completion)
        );
        Assert.Contains("Body size 1001", e.Message);
        Assert.Contains("MaxMessageSize 1000", e.Message);
        await Assert.ThrowsAsync<AmqpProtocolException>(() => Within(conn.Completion));
    }

    [Fact]
    public async Task A_header_over_MaxMessageSize_closes_the_connection_before_the_body()
    {
        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(
                Ct,
                new ConnectionOptions { MaxMessageSize = 1024 }
            );
            AmqpChannel ch = await broker.OpenChannelAsync(Ct);
            Task<AmqpConsumer> consume = ch.BasicConsumeAsync("q", cancellationToken: Ct);
            Assert.Equal(Method.BasicConsume, (await broker.ReadAsync(Ct)).Method);
            await broker.SendAsync(ch.Id, Method.BasicConsumeOk, [1, (byte)'t'], Ct);
            AmqpConsumer consumer = await Within(consume);

            await broker.SendFramesAsync(
                [
                    .. FakeBroker.MethodFrame(
                        ch.Id,
                        Method.BasicDeliver,
                        [1, (byte)'t', .. FakeBroker.U64(1), 0, 0, 1, (byte)'q']
                    ),
                    .. FakeBroker.EncodeFrame(
                        FrameType.Header,
                        ch.Id,
                        [.. FakeBroker.U16(60), 0, 0, .. FakeBroker.U64(1025), 0, 0]
                    ),
                ],
                Ct
            );

            FakeBroker.Frame close = await broker.ReadAsync(Ct);
            Assert.Equal(Method.ConnectionClose, close.Method);
            Assert.Equal(501, BinaryPrimitives.ReadUInt16BigEndian(close.Payload.AsSpan(4)));
            await broker.SendAsync(0, Method.ConnectionCloseOk, [], Ct);
            var e = await Assert.ThrowsAnyAsync<AmqpException>(() => Within(conn.Completion));
            Assert.Contains(
                $"Body size 1025 on channel {ch.Id} is larger than MaxMessageSize 1024",
                e.Message
            );
            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(consumer.Completion));
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains("MaxMessageSize", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task Method_and_header_frames_split_across_buffer_segments_are_read_intact()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task<AmqpConsumer> consume = ch.BasicConsumeAsync("q", cancellationToken: Ct);
        Assert.Equal(Method.BasicConsume, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.BasicConsumeOk, [1, (byte)'t'], Ct);
        AmqpConsumer consumer = await Within(consume);
        const int count = 10_000;
        using var deliveries = new MemoryStream();
        for (int i = 1; i <= count; i++)
        {
            byte[] body = FakeBroker.U32((uint)i);
            byte[] deliver =
            [
                1,
                (byte)'t',
                .. FakeBroker.U64((ulong)i),
                0,
                0,
                .. FakeBroker.ShortString(new string('k', i % 61)),
            ];
            byte[] header =
            [
                .. FakeBroker.U16(60),
                0,
                0,
                .. FakeBroker.U64((ulong)body.Length),
                0,
                0x80, // message-id
                .. FakeBroker.ShortString($"m{i}"),
            ];
            deliveries.Write(FakeBroker.MethodFrame(ch.Id, Method.BasicDeliver, deliver));
            deliveries.Write(FakeBroker.EncodeFrame(FrameType.Header, ch.Id, header));
            deliveries.Write(FakeBroker.EncodeFrame(FrameType.Body, ch.Id, body));
        }

        Task send = broker.SendFramesAsync(deliveries.ToArray(), Ct);

        for (int i = 1; i <= count; i++)
        {
            Message msg = await consumer.Reader.ReadAsync(Ct);
            Assert.Equal((ulong)i, msg.DeliveryTag);
            Assert.Equal(new string('k', i % 61), msg.RoutingKey);
            Assert.Equal($"m{i}", msg.Properties.MessageId);
            Assert.Equal(FakeBroker.U32((uint)i), msg.Body.ToArray());
        }
        await Within(send);
    }

    [Fact]
    public async Task Tx_commit_publishes_and_rollback_discards()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await ch.TxSelectAsync(Ct);

        await ch.BasicPublishAsync("rolled-back"u8.ToArray(), "", queue, cancellationToken: Ct);
        await ch.TxRollbackAsync(Ct);
        await ch.BasicPublishAsync("committed"u8.ToArray(), "", queue, cancellationToken: Ct);
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
        await ch.TxCommitAsync(Ct);

        Message? msg = await ch.BasicGetAsync(queue, cancellationToken: Ct);
        Assert.Equal("committed", msg!.BodyString);
        await msg.AckAsync(Ct);
        await ch.TxRollbackAsync(Ct);
        Assert.Null(await ch.BasicGetAsync(queue, true, Ct));
        await msg.Channel.BasicRecoverAsync(cancellationToken: Ct);
        Message? back = await ch.BasicGetAsync(queue, true, Ct);
        Assert.Equal("committed", back!.BodyString);
    }

    private async Task FillAsync(AmqpChannel ch, string queue, int count)
    {
        for (int i = 0; i < count; i++)
            await ch.BasicPublishAsync(BitConverter.GetBytes(i), "", queue, cancellationToken: Ct);
        while (await MessageCountAsync(ch, queue) < count)
            await Task.Delay(20, Ct);
    }

    [Fact]
    public async Task BasicGetAsync_with_no_ack_marks_the_message_so_ack_does_nothing()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await FillAsync(ch, queue, 1);

        Message msg = (await ch.BasicGetAsync(queue, noAck: true, Ct))!;
        await msg.AckAsync(Ct);

        Assert.True(msg.NoAck);
        await ch.BasicQosAsync(1, cancellationToken: Ct);
        Assert.False(ch.IsClosed, ch.CloseReason?.Message);
    }
}
