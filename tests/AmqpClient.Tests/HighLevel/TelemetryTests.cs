using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

[CollectionDefinition(nameof(TelemetryTests), DisableParallelization = true)]
public sealed class TelemetryDefinition;

/// <summary>
/// Spans and metrics, seen through an <see cref="ActivityListener"/> and a
/// <see cref="MeterListener"/>.
/// </summary>
/// <remarks>
/// The listeners are process-wide, so these tests run alone, and the measurements are only of
/// their own clients.
/// </remarks>
[Collection(nameof(TelemetryTests))]
public class TelemetryTests
{
    private sealed record Measurement(string Name, double Value, Dictionary<string, object?> Tags);

    /// <summary>Records the spans and measurements of the library until disposed.</summary>
    private sealed class Recorder : IDisposable
    {
        private readonly ActivityListener _spans;
        private readonly MeterListener _metrics;
        private readonly ConcurrentQueue<Activity> _stopped = new();
        private readonly ConcurrentQueue<Measurement> _measurements = new();

        public Recorder()
        {
            _spans = new ActivityListener
            {
                ShouldListenTo = s => s.Name == "CloudAMQP.AmqpClient",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                    ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = _stopped.Enqueue,
            };
            ActivitySource.AddActivityListener(_spans);
            _metrics = new MeterListener
            {
                InstrumentPublished = (instrument, listener) =>
                {
                    if (instrument.Meter.Name == "CloudAMQP.AmqpClient")
                        listener.EnableMeasurementEvents(instrument);
                },
            };
            _metrics.SetMeasurementEventCallback<long>(
                (instrument, value, tags, _) => Record(instrument, value, tags)
            );
            _metrics.SetMeasurementEventCallback<double>(
                (instrument, value, tags, _) => Record(instrument, value, tags)
            );
            _metrics.Start();
        }

        private void Record(
            Instrument instrument,
            double value,
            ReadOnlySpan<KeyValuePair<string, object?>> tags
        ) =>
            _measurements.Enqueue(
                new Measurement(
                    instrument.Name,
                    value,
                    new Dictionary<string, object?>(tags.ToArray())
                )
            );

        public Activity[] Spans(string name) =>
            _stopped.Where(a => a.DisplayName == name).ToArray();

        public Task<Activity> SpanAsync(string name) => SpanAsync(name, _ => true);

        public async Task<Activity> SpanAsync(string name, Func<Activity, bool> match)
        {
            await Wait.UntilAsync(() => Spans(name).Any(match), $"span '{name}'");
            return Spans(name).Single(match);
        }

        public Measurement[] Measurements(string name, string? operation = null) =>
            _measurements
                .Where(m =>
                    m.Name == name
                    && (
                        operation is null
                        || Equals(m.Tags.GetValueOrDefault("messaging.operation.name"), operation)
                    )
                )
                .ToArray();

        public void Dispose()
        {
            _spans.Dispose();
            _metrics.Dispose();
        }
    }

    [Fact]
    public async Task A_publish_span_is_the_parent_of_the_process_span_through_the_headers()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var handled = Wait.Signal<Message>();
        await queue.SubscribeAsync(
            m =>
            {
                handled.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync(
            "hi",
            new MessageProperties { MessageId = "m1" },
            cancellationToken: Wait.Ct
        );
        Message message = await Wait.For(handled.Task);
        Activity process = await recorder.SpanAsync($"process {queue.Name}");

        Activity publish = Assert.Single(recorder.Spans($"publish {queue.Name}"));
        Assert.Equal(ActivityKind.Producer, publish.Kind);
        Assert.Equal("rabbitmq", publish.GetTagItem("messaging.system.name"));
        Assert.Equal("publish", publish.GetTagItem("messaging.operation.name"));
        Assert.Equal("send", publish.GetTagItem("messaging.operation.type"));
        Assert.Equal(queue.Name, publish.GetTagItem("messaging.destination.name"));
        Assert.Equal(queue.Name, publish.GetTagItem("rabbitmq.destination.routing_key"));
        Assert.Equal("m1", publish.GetTagItem("messaging.message.id"));
        var broker = ConnectionOptions.Parse(Broker.Uri);
        Assert.Equal(broker.Host, publish.GetTagItem("server.address"));
        Assert.Equal(broker.Port, publish.GetTagItem("server.port"));
        Assert.Equal(ActivityStatusCode.Unset, publish.Status);
        Assert.Equal(
            $"00-{publish.TraceId}-{publish.SpanId}-01",
            message.Properties.Headers!["traceparent"]
        );

        Assert.Equal(ActivityKind.Consumer, process.Kind);
        Assert.Equal(publish.TraceId, process.TraceId);
        Assert.Equal(publish.SpanId, process.ParentSpanId);
        Assert.Equal("process", process.GetTagItem("messaging.operation.name"));
        Assert.Equal("process", process.GetTagItem("messaging.operation.type"));
        Assert.Equal(queue.Name, process.GetTagItem("messaging.destination.name"));
        Assert.Equal("m1", process.GetTagItem("messaging.message.id"));
        Assert.Equal(2, process.GetTagItem("messaging.message.body.size"));
        Assert.Equal(message.DeliveryTag, process.GetTagItem("rabbitmq.message.delivery_tag"));
        Assert.Equal("ack", process.GetTagItem("amqp.client.settle.outcome"));
        Assert.Equal(ActivityStatusCode.Unset, process.Status);
    }

    [Fact]
    public async Task A_publish_to_an_exchange_is_named_after_the_exchange()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.BindAsync("amq.topic", queue.Name, cancellationToken: Wait.Ct);

        await client.PublishAndForgetAsync(
            "hi",
            "amq.topic",
            queue.Name,
            cancellationToken: Wait.Ct
        );
        Message message = (await Wait.For(GetEventuallyAsync(queue)))!;

        Activity publish = Assert.Single(recorder.Spans("publish amq.topic"), a =>
            Equals(a.GetTagItem("rabbitmq.destination.routing_key"), queue.Name)
        );
        Assert.Equal($"amq.topic:{queue.Name}", publish.GetTagItem("messaging.destination.name"));
        Activity receive = Assert.Single(recorder.Spans($"receive {queue.Name}"), a =>
            a.Links.Any()
        );
        Assert.Equal($"amq.topic:{queue.Name}", receive.GetTagItem("messaging.destination.name"));
        Assert.Equal(publish.TraceId, Assert.Single(receive.Links).Context.TraceId);
        Assert.Equal(publish.SpanId, Assert.Single(receive.Links).Context.SpanId);
        Assert.Equal(ActivityKind.Client, receive.Kind);
        Assert.Equal("receive", receive.GetTagItem("messaging.operation.type"));
        Assert.Equal("hi", message.BodyString);
    }

    private static async Task<Message?> GetEventuallyAsync(AmqpQueue queue)
    {
        Message? message = null;
        await Wait.UntilAsync(
            async () => (message = await queue.GetAsync(noAck: true, Wait.Ct)) is not null,
            $"a message on {queue.Name}"
        );
        return message;
    }

    [Fact]
    public async Task A_traceparent_that_the_caller_set_is_kept_and_parents_the_process_span()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var handled = Wait.Signal<Message>();
        await queue.SubscribeAsync(
            m =>
            {
                handled.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        var caller = ActivityContext.Parse(
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            null
        );
        var headers = new Dictionary<string, object?>
        {
            ["traceparent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        };

        await queue.PublishAsync(
            "hi",
            new MessageProperties { Headers = headers },
            cancellationToken: Wait.Ct
        );
        Message message = await Wait.For(handled.Task);
        Activity process = await recorder.SpanAsync($"process {queue.Name}");

        Assert.Equal(["traceparent"], headers.Keys);
        Assert.Equal(
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            message.Properties.Headers!["traceparent"]
        );
        Assert.Equal(caller.TraceId, process.TraceId);
        Assert.Equal(caller.SpanId, process.ParentSpanId);
    }

    [Fact]
    public async Task A_message_without_a_traceparent_starts_a_trace_also_inside_another_span()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);
        using (new Activity("startup").Start())
            await queue.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct);

        await channel.BasicPublishAsync(
            "hi"u8.ToArray(),
            "",
            queue.Name,
            cancellationToken: Wait.Ct
        );
        Activity process = await recorder.SpanAsync($"process {queue.Name}");

        Assert.Equal(default, process.ParentSpanId);
        await channel.CloseAsync(cancellationToken: Wait.Ct);
    }

    [Fact]
    public async Task A_handler_that_throws_ends_the_process_span_with_an_error()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.SubscribeAsync(
            m =>
                m.Redelivered
                    ? Task.CompletedTask
                    : throw new InvalidOperationException("fail once"),
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("hi", cancellationToken: Wait.Ct);
        Activity failed = await recorder.SpanAsync($"process {queue.Name}", a =>
            a.Status == ActivityStatusCode.Error
        );
        Activity succeeded = await recorder.SpanAsync($"process {queue.Name}", a =>
            a.Status != ActivityStatusCode.Error
        );

        Assert.Equal("fail once", failed.StatusDescription);
        Assert.Equal("System.InvalidOperationException", failed.GetTagItem("error.type"));
        Assert.Equal("requeue", failed.GetTagItem("amqp.client.settle.outcome"));
        Assert.Null(succeeded.GetTagItem("error.type"));
        Assert.Equal("ack", succeeded.GetTagItem("amqp.client.settle.outcome"));
        Assert.Equal(failed.ParentSpanId, succeeded.ParentSpanId);
    }

    [Fact]
    public async Task A_handler_that_settles_the_message_itself_gets_no_settle_outcome()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.SubscribeAsync(
            async m =>
            {
                if (m.BodyString == "reject")
                {
                    await m.RejectAsync(requeue: false, Wait.Ct);
                    return;
                }
                await m.AckAsync(Wait.Ct);
                throw new InvalidOperationException("after the ack");
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("reject", cancellationToken: Wait.Ct);
        await queue.PublishAsync("ack", cancellationToken: Wait.Ct);
        Activity rejected = await recorder.SpanAsync($"process {queue.Name}", a =>
            a.Status != ActivityStatusCode.Error
        );
        Activity failed = await recorder.SpanAsync($"process {queue.Name}", a =>
            a.Status == ActivityStatusCode.Error
        );

        Assert.Null(rejected.GetTagItem("amqp.client.settle.outcome"));
        Assert.Null(failed.GetTagItem("amqp.client.settle.outcome"));
        Assert.Empty(recorder.Measurements("amqp.client.settled.messages"));
    }

    [Fact]
    public async Task An_RPC_call_is_the_parent_of_the_server_span()
    {
        using var recorder = new Recorder();
        await using var names = new Names();
        string queue = names.Queue("rpc");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<int, int>(
            queue,
            r => Task.FromResult(r * 2),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Message reply = await client.RpcCallAsync(
            queue,
            21,
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Activity process = await recorder.SpanAsync($"process {queue}");

        Assert.Equal(42, reply.Parse<int>());
        Activity call = Assert.Single(recorder.Spans($"call {queue}"));
        Assert.Equal(ActivityKind.Client, call.Kind);
        Assert.Equal(ActivityStatusCode.Unset, call.Status);
        Assert.Equal(queue, call.GetTagItem("messaging.destination.name"));
        Assert.Equal(
            reply.Properties.CorrelationId,
            call.GetTagItem("messaging.message.conversation_id")
        );
        Assert.Equal(ActivityKind.Server, process.Kind);
        Assert.Equal(call.TraceId, process.TraceId);
        Assert.Equal(call.SpanId, process.ParentSpanId);
        Assert.Equal(
            reply.Properties.CorrelationId,
            process.GetTagItem("messaging.message.conversation_id")
        );
    }

    [Fact]
    public async Task An_RPC_call_that_times_out_ends_with_an_error()
    {
        using var recorder = new Recorder();
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("rpc-timeout"), cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                queue.Name,
                1,
                TimeSpan.FromMilliseconds(50),
                cancellationToken: Wait.Ct
            )
        );

        Activity call = Assert.Single(recorder.Spans($"call {queue.Name}"));
        Assert.Equal(ActivityStatusCode.Error, call.Status);
        Assert.Equal("System.TimeoutException", call.GetTagItem("error.type"));
        Assert.Matches(
            "^[0-9a-f]{32}$",
            (string)call.GetTagItem("messaging.message.conversation_id")!
        );
        Measurement sent = Assert.Single(
            recorder.Measurements("messaging.client.sent.messages", "call")
        );
        Assert.Equal("System.TimeoutException", sent.Tags["error.type"]);
    }

    [Fact]
    public async Task Publishing_and_consuming_record_metrics()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int calls = 0;
        await queue.SubscribeAsync(
            _ =>
                Interlocked.Increment(ref calls) == 1
                    ? throw new InvalidOperationException("fail once")
                    : Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("hi", cancellationToken: Wait.Ct);
        await queue.PublishAndForgetAsync("hi", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(
            () => recorder.Measurements("messaging.process.duration").Length == 3,
            "3 processed messages"
        );

        Measurement[] sent = recorder.Measurements("messaging.client.sent.messages", "publish");
        Assert.Equal(2, sent.Sum(m => m.Value));
        Assert.All(sent, m => Assert.Equal("rabbitmq", m.Tags["messaging.system.name"]));
        Assert.All(sent, m => Assert.False(m.Tags.ContainsKey("error.type")));
        Assert.Equal(
            2,
            recorder.Measurements("messaging.client.operation.duration", "publish").Length
        );
        Measurement confirm = Assert.Single(recorder.Measurements("amqp.client.publish.confirms"));
        Assert.Equal("ack", confirm.Tags["amqp.client.confirm.outcome"]);
        Assert.Equal(
            3,
            recorder.Measurements("messaging.client.consumed.messages", "process").Sum(m => m.Value)
        );
        Assert.Single(recorder.Measurements("messaging.process.duration"), m =>
            Equals(m.Tags.GetValueOrDefault("error.type"), "System.InvalidOperationException")
        );
        Assert.Equal(
            ["ack", "ack", "requeue"],
            recorder
                .Measurements("amqp.client.settled.messages")
                .Select(m => (string)m.Tags["amqp.client.settle.outcome"]!)
                .Order()
        );
    }

    [Fact]
    public async Task A_returned_publish_ends_its_span_with_an_error_and_is_counted()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        string unbound = Broker.Name("unbound");

        await Assert.ThrowsAsync<PublishReturnedException>(() =>
            client.PublishAsync(
                "returned",
                "amq.direct",
                unbound,
                mandatory: true,
                cancellationToken: Wait.Ct
            )
        );
        await client.PublishAndForgetAsync(
            "returned",
            "amq.direct",
            unbound,
            mandatory: true,
            cancellationToken: Wait.Ct
        );
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));

        Activity publish = Assert.Single(recorder.Spans("publish amq.direct"), a =>
            a.Status == ActivityStatusCode.Error
        );
        Assert.Equal("CloudAMQP.Amqp.PublishReturnedException", publish.GetTagItem("error.type"));
        Assert.Single(recorder.Measurements("messaging.client.sent.messages", "publish"), m =>
            Equals(
                m.Tags.GetValueOrDefault("error.type"),
                "CloudAMQP.Amqp.PublishReturnedException"
            )
        );
        Measurement confirm = Assert.Single(recorder.Measurements("amqp.client.publish.confirms"));
        Assert.Equal("ack", confirm.Tags["amqp.client.confirm.outcome"]);
        Assert.Equal(2, recorder.Measurements("amqp.client.publish.returns").Sum(m => m.Value));
    }

    [Fact]
    public async Task A_get_from_an_empty_queue_makes_no_span()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();

        Assert.Null(await queue.GetAsync(cancellationToken: Wait.Ct));
        await queue.PublishAsync("hi", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(
            async () => await queue.GetAsync(noAck: true, Wait.Ct) is not null,
            "a message"
        );

        Activity receive = Assert.Single(recorder.Spans($"receive {queue.Name}"));
        Assert.Equal(queue.Name, receive.GetTagItem("messaging.destination.name"));
        Assert.Single(recorder.Measurements("messaging.client.operation.duration", "receive"));
    }

    [Fact]
    public async Task A_message_that_cannot_be_decoded_is_counted()
    {
        using var recorder = new Recorder();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var plain = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();

        await plain.PublishAsync("plain", "", queue.Name, cancellationToken: Wait.Ct);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            queue.GetAsync(cancellationToken: Wait.Ct)
        );

        Measurement error = Assert.Single(recorder.Measurements("amqp.client.decode.errors"));
        Assert.Equal("CloudAMQP.Amqp.MessageDecodeException", error.Tags["error.type"]);
        Measurement settled = Assert.Single(recorder.Measurements("amqp.client.settled.messages"));
        Assert.Equal("reject", settled.Tags["amqp.client.settle.outcome"]);
        Activity receive = Assert.Single(recorder.Spans($"receive {queue.Name}"));
        Assert.Equal(ActivityStatusCode.Error, receive.Status);
    }

    [Fact]
    public async Task A_reconnect_is_counted()
    {
        using var recorder = new Recorder();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri(), Clients.Fast());

        proxy.Cut();
        await Wait.UntilAsync(
            () => recorder.Measurements("amqp.client.reconnects").Length == 1,
            "a reconnect"
        );

        Assert.Equal(
            proxy.Port,
            Assert.Single(recorder.Measurements("amqp.client.reconnects")).Tags["server.port"]
        );
    }

    [Fact]
    public async Task Without_a_listener_nothing_is_added_to_the_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        using var parent = new Activity("caller").Start();
        var handled = Wait.Signal<Message>();
        await queue.SubscribeAsync(
            m =>
            {
                handled.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("hi", cancellationToken: Wait.Ct);
        Message message = await Wait.For(handled.Task);

        Assert.Null(message.Properties.Headers);
    }
}
