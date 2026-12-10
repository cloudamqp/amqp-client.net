using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace CloudAMQP.Amqp;

/// <summary>
/// The spans and metrics of <see cref="AmqpClient"/>, after the OpenTelemetry semantic
/// conventions for messaging and RabbitMQ (v1.45.0).
/// </summary>
internal static class Telemetry
{
    public const string Name = "CloudAMQP.AmqpClient";

    private static readonly string? Version = typeof(Telemetry)
        .Assembly.GetName()
        .Version?.ToString();

    public static readonly ActivitySource Source = new(Name, Version);

    private static readonly Meter Meter = new(Name, Version);

    private static readonly InstrumentAdvice<double> DurationBuckets = new()
    {
        HistogramBucketBoundaries =
        [
            0.005,
            0.01,
            0.025,
            0.05,
            0.075,
            0.1,
            0.25,
            0.5,
            0.75,
            1,
            2.5,
            5,
            7.5,
            10,
        ],
    };

    public static readonly Counter<long> SentMessages = Meter.CreateCounter<long>(
        "messaging.client.sent.messages",
        "{message}",
        "Number of messages producer attempted to send to the broker."
    );

    public static readonly Counter<long> ConsumedMessages = Meter.CreateCounter<long>(
        "messaging.client.consumed.messages",
        "{message}",
        "Number of messages that were delivered to the application."
    );

    public static readonly Histogram<double> OperationDuration = Meter.CreateHistogram(
        "messaging.client.operation.duration",
        "s",
        "Duration of messaging operation initiated by a producer or consumer client.",
        advice: DurationBuckets
    );

    public static readonly Histogram<double> ProcessDuration = Meter.CreateHistogram(
        "messaging.process.duration",
        "s",
        "Duration of processing operation.",
        advice: DurationBuckets
    );

    public static readonly Counter<long> Confirms = Meter.CreateCounter<long>(
        "amqp.client.publish.confirms",
        "{confirm}",
        "Number of publishes that the broker confirmed, by outcome: ack or nack."
    );

    public static readonly Counter<long> Returns = Meter.CreateCounter<long>(
        "amqp.client.publish.returns",
        "{return}",
        "Number of mandatory publishes that the broker returned because it could not route them."
    );

    public static readonly Counter<long> SettledMessages = Meter.CreateCounter<long>(
        "amqp.client.settled.messages",
        "{message}",
        "Number of messages that the client settled, by outcome: ack, reject or requeue."
    );

    public static readonly Counter<long> DecodeErrors = Meter.CreateCounter<long>(
        "amqp.client.decode.errors",
        "{error}",
        "Number of messages that the client could not decode."
    );

    public static readonly Counter<long> Reconnects = Meter.CreateCounter<long>(
        "amqp.client.reconnects",
        "{reconnect}",
        "Number of times the client connected again after the connection was lost."
    );

    public const string ConfirmOutcome = "amqp.client.confirm.outcome";
    public const string SettleOutcome = "amqp.client.settle.outcome";

    public static bool Processing => Source.HasListeners() || ProcessDuration.Enabled;

    public static bool Receiving => Source.HasListeners() || OperationDuration.Enabled;

    public static bool Publishing =>
        Source.HasListeners()
        || SentMessages.Enabled
        || OperationDuration.Enabled
        || Confirms.Enabled;

    /// <summary>
    /// <c>messaging.destination.name</c> of RabbitMQ: exchange, routing key and, on consume,
    /// queue, without the empty parts and without a queue that equals the routing key.
    /// </summary>
    public static string Destination(string? exchange, string? routingKey, string? queue)
    {
        string name = exchange ?? "";
        if (!string.IsNullOrEmpty(routingKey))
            name = name.Length == 0 ? routingKey : $"{name}:{routingKey}";
        if (!string.IsNullOrEmpty(queue) && queue != routingKey)
            name = name.Length == 0 ? queue : $"{name}:{queue}";
        return name.Length == 0 ? "amq.default" : name;
    }

    /// <summary>
    /// A copy of <paramref name="properties"/> with the context of <paramref name="activity"/>
    /// added to the headers. Headers that are set already are kept. Also tags the span with the
    /// message ID and correlation ID.
    /// </summary>
    public static MessageProperties Inject(Activity activity, MessageProperties? properties)
    {
        var headers = properties?.Headers is { } set
            ? new Dictionary<string, object?>(set)
            : new Dictionary<string, object?>();
        DistributedContextPropagator.Current.Inject(
            activity,
            headers,
            static (carrier, name, value) =>
                ((Dictionary<string, object?>)carrier!).TryAdd(name, value)
        );
        if (activity.IsAllDataRequested)
        {
            activity.SetTag("messaging.message.id", properties?.MessageId);
            activity.SetTag("messaging.message.conversation_id", properties?.CorrelationId);
        }
        return properties is null
            ? new MessageProperties { Headers = headers }
            : properties with
            {
                Headers = headers,
            };
    }

    /// <summary>The context that the publisher put in the headers, or default.</summary>
    public static ActivityContext Extract(MessageProperties properties)
    {
        if (properties.Headers is null)
            return default;
        DistributedContextPropagator.Current.ExtractTraceIdAndState(
            properties.Headers,
            static (
                object? carrier,
                string name,
                out string? value,
                out IEnumerable<string>? values
            ) =>
            {
                values = null;
                value = ((IDictionary<string, object?>)carrier!).TryGetValue(name, out object? v)
                    ? v as string
                    : null;
            },
            out string? traceParent,
            out string? traceState
        );
        ActivityContext.TryParse(
            traceParent,
            traceState,
            isRemote: true,
            out ActivityContext parent
        );
        return parent;
    }

    public static void SetMessage(Activity activity, Message message)
    {
        if (!activity.IsAllDataRequested)
            return;
        activity.SetTag("rabbitmq.message.delivery_tag", message.DeliveryTag);
        activity.SetTag("messaging.message.id", message.Properties.MessageId);
        activity.SetTag("messaging.message.conversation_id", message.Properties.CorrelationId);
        activity.SetTag("messaging.message.body.size", message.Body.Length);
    }

    public static void Fail(Activity? activity, Exception error)
    {
        activity?.SetStatus(ActivityStatusCode.Error, error.Message);
        activity?.SetTag("error.type", error.GetType().FullName);
    }
}

public sealed partial class AmqpClient
{
    /// <summary>
    /// Starts a span, or returns null when nobody listens. A span with a
    /// <paramref name="queue"/> is named after it, others after the exchange, or the routing key
    /// for the default exchange. <paramref name="parentFrom"/> gives the parent from its headers.
    /// A span with a <paramref name="startTime"/> started earlier.
    /// </summary>
    internal Activity? StartActivity(
        ActivityKind kind,
        string operation,
        string operationType,
        string? exchange,
        string? routingKey,
        string? queue,
        MessageProperties? parentFrom = null,
        IEnumerable<ActivityLink>? links = null,
        DateTimeOffset startTime = default
    )
    {
        if (!Telemetry.Source.HasListeners())
            return null;
        var tags = new TagList
        {
            { "messaging.system.name", "rabbitmq" },
            { "messaging.operation.name", operation },
            { "messaging.operation.type", operationType },
            { "messaging.destination.name", Telemetry.Destination(exchange, routingKey, queue) },
            { "server.address", _connectionOptions.Host },
            { "server.port", _serverPort },
        };
        if (!string.IsNullOrEmpty(routingKey))
            tags.Add("rabbitmq.destination.routing_key", routingKey);
        string target = queue
            ?? (
                !string.IsNullOrEmpty(exchange) ? exchange
                : !string.IsNullOrEmpty(routingKey) ? routingKey
                : "amq.default"
            );
        return Telemetry.Source.StartActivity(
            $"{operation} {target}",
            kind,
            parentFrom is null ? default : Telemetry.Extract(parentFrom),
            tags,
            links,
            startTime
        );
    }

    /// <summary>Tags for a measurement. Check that the instrument is enabled first.</summary>
    internal TagList MetricTags(string? operation, Exception? error = null)
    {
        var tags = new TagList
        {
            { "messaging.system.name", "rabbitmq" },
            { "server.address", _connectionOptions.Host },
            { "server.port", _serverPort },
        };
        if (operation is not null)
            tags.Add("messaging.operation.name", operation);
        if (error is not null)
            tags.Add("error.type", error.GetType().FullName);
        return tags;
    }

    internal void RecordDuration(
        Histogram<double> histogram,
        string operation,
        string operationType,
        long started,
        Exception? error
    )
    {
        if (!histogram.Enabled)
            return;
        TagList tags = MetricTags(operation, error);
        tags.Add("messaging.operation.type", operationType);
        histogram.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
    }

    internal void CountSettled(Message message, string outcome)
    {
        if (message.NoAck || !Telemetry.SettledMessages.Enabled)
            return;
        TagList tags = MetricTags(null);
        tags.Add(Telemetry.SettleOutcome, outcome);
        Telemetry.SettledMessages.Add(1, tags);
    }

    internal void CountDecodeError(string operation, Exception error)
    {
        if (Telemetry.DecodeErrors.Enabled)
            Telemetry.DecodeErrors.Add(1, MetricTags(operation, error));
    }

    internal void CountConsumed(string operation)
    {
        if (Telemetry.ConsumedMessages.Enabled)
            Telemetry.ConsumedMessages.Add(1, MetricTags(operation));
    }

    /// <summary>
    /// Ends the span of a publish or RPC call and records its metrics.
    /// </summary>
    private void Published(
        Activity? activity,
        string operation,
        long started,
        Exception? error,
        bool confirm
    )
    {
        if (error is not null)
            Telemetry.Fail(activity, error);
        activity?.Dispose();
        if (Telemetry.SentMessages.Enabled)
            Telemetry.SentMessages.Add(1, MetricTags(operation, error));
        RecordDuration(Telemetry.OperationDuration, operation, "send", started, error);
        if (
            confirm
            && error is null or PublishNackedException or PublishReturnedException
            && Telemetry.Confirms.Enabled
        )
        {
            TagList tags = MetricTags(null);
            tags.Add(Telemetry.ConfirmOutcome, error is PublishNackedException ? "nack" : "ack");
            Telemetry.Confirms.Add(1, tags);
        }
    }
}
