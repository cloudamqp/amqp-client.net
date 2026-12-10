using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>
/// A consumer created by <see cref="AmqpClient.SubscribeAsync"/>. It starts again after a
/// reconnect.
/// </summary>
/// <remarks>
/// The subscription runs on its own channel. It starts again on the new connection after a
/// reconnect, or on a new channel when its channel closes. If the broker refuses that, for
/// example because another consumer holds the queue for a moment or because the queue is gone,
/// the subscription tries again with the reconnect backoff. By default it keeps trying until it
/// is cancelled or the client stops. With <see cref="ClientOptions.MaxRetries"/> it stops after
/// that many refused attempts.
/// </remarks>
public sealed class Subscription : IAsyncDisposable
{
    private readonly AmqpClient _client;
    private readonly SubscribeOptions _options;
    private readonly Func<Message, Task>? _handler;
    private readonly CancellationTokenSource _stop = new();
    private readonly TaskCompletionSource _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly object _lock = new();
    private TaskCompletionSource<AmqpConsumer> _current = NewCurrent();
    private Task _workers = Task.CompletedTask;
    private int _stopped;
    private int _decodeFailures;

    // Stream offsets of the messages read and not settled, the offset after the highest settled
    // one, and the lowest requeued one
    private readonly Dictionary<Message, long> _unsettled = [];
    private long? _settledNext;
    private long? _requeued;
    private readonly bool _resumeAtOffset;
    private int _prefetchWarning;

    internal Subscription(
        AmqpClient client,
        AmqpQueue queue,
        Func<Message, Task>? handler,
        SubscribeOptions options
    )
    {
        _completion.Task.ObserveFault();
        _client = client;
        Queue = queue;
        _handler = handler;
        _options = options with { Arguments = FieldTable.Copy(options.Arguments) };
        bool brokerTracks =
            _options.Arguments?.ContainsKey("x-stream-offset") == true
                ? _options.Arguments.GetValueOrDefault("x-stream-automatic-offset-tracking")
                    is true
                        or "true"
                : _options.ConsumerTag.Length > 0;
        _resumeAtOffset = !brokerTracks;
        _prefetchWarning = brokerTracks && _options.Prefetch > 1 ? 1 : 0;
    }

    /// <summary>The queue consumed from.</summary>
    public AmqpQueue Queue { get; }

    /// <summary>Consumer tag of the current consumer, or null while disconnected.</summary>
    public string? ConsumerTag =>
        _current.Task.IsCompletedSuccessfully ? _current.Task.Result.ConsumerTag : null;

    /// <summary>
    /// True after <see cref="CancelAsync"/> or <see cref="AmqpClient.StopAsync"/>, when the broker
    /// cancelled the consumer or refused to start it again
    /// <see cref="ClientOptions.MaxRetries"/> times, or when the client gave up reconnecting.
    /// </summary>
    public bool IsStopped => Volatile.Read(ref _stopped) == 1;

    /// <summary>
    /// Completes when the subscription stops. Faults when the subscription stops because of an
    /// error.
    /// </summary>
    /// <remarks>
    /// It faults with <see cref="ConsumerCancelledException"/>
    /// if the broker cancelled it, for example because the queue was deleted, with
    /// <see cref="ChannelClosedException"/> if the broker refused to start it again
    /// <see cref="ClientOptions.MaxRetries"/> times after a reconnect or after its channel closed,
    /// and with <see cref="ConnectionClosedException"/> if the client gave up reconnecting. Without
    /// <see cref="ClientOptions.MaxRetries"/>, a subscription that the broker keeps refusing does
    /// not complete: it keeps trying. Reading it is optional: an unread fault does not reach
    /// <see cref="TaskScheduler.UnobservedTaskException"/>.
    /// </remarks>
    public Task Completion => _completion.Task;

    private static TaskCompletionSource<AmqpConsumer> NewCurrent() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal void StartWorkers()
    {
        if (_handler is null)
            return;
        var workers = new Task[Math.Max(1, _options.Workers)];
        for (int i = 0; i < workers.Length; i++)
            workers[i] = Task.Run(WorkerAsync);
        _workers = Task.WhenAll(workers);
    }

    /// <summary>
    /// Starts consuming on <paramref name="connection"/>, on a new channel. With
    /// <paramref name="declare"/> it first declares the queue and its bindings again there. On a
    /// stream, unless the broker tracks the offset, it starts at the lowest offset read and not
    /// settled or requeued, or after the highest settled one, whichever is lower. Settles of the
    /// messages read before then no longer count.
    /// </summary>
    internal async Task ResumeAsync(
        AmqpConnection connection,
        bool declare,
        CancellationToken cancellationToken
    )
    {
        IReadOnlyDictionary<string, object?>? arguments = _options.Arguments;
        lock (_unsettled)
        {
            long? offset = _settledNext;
            foreach (long unsettled in _unsettled.Values)
                offset = Math.Min(offset ?? unsettled, unsettled);
            if (_requeued is { } requeued)
                offset = Math.Min(offset ?? requeued, requeued);
            if (offset is not null)
            {
                arguments = new Dictionary<string, object?>(
                    arguments ?? new Dictionary<string, object?>()
                )
                {
                    ["x-stream-offset"] = offset,
                };
                _unsettled.Clear();
                _settledNext = offset;
                _requeued = null;
            }
        }
        AmqpChannel channel = await connection
            .OpenChannelAsync(cancellationToken)
            .ConfigureAwait(false);
        try
        {
            if (declare)
                await _client
                    .Topology.RestoreQueueAsync(Queue, channel, cancellationToken)
                    .ConfigureAwait(false);
            await channel
                .BasicQosAsync(_options.Prefetch, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            AmqpConsumer consumer = await channel
                .BasicConsumeAsync(
                    Queue.Name,
                    _options.NoAck,
                    _options.Exclusive,
                    _options.ConsumerTag,
                    arguments,
                    cancellationToken
                )
                .ConfigureAwait(false);
            bool stopped;
            lock (_lock)
            {
                // CancelAsync stops, then reads _current under this lock: one side sees the other
                stopped = IsStopped;
                // A resume on a lost connection must not replace the consumer of the next one
                if (!stopped && !connection.IsClosed)
                {
                    if (_current.Task.IsCompleted)
                        _current = NewCurrent();
                    _current.SetResult(consumer);
                }
            }
            if (stopped)
                await channel.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            await channel.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Waits for a consumer other than <paramref name="ended"/>. Null when the subscription is
    /// stopped. If <paramref name="ended"/> lost its channel but not its connection, the first
    /// caller starts a new consumer.
    /// </summary>
    private async Task<AmqpConsumer?> NextConsumerAsync(AmqpConsumer? ended)
    {
        Task<AmqpConsumer> next;
        bool channelClosed = false;
        lock (_lock)
        {
            if (
                ended is not null
                && _current.Task.IsCompletedSuccessfully
                && _current.Task.Result == ended
            )
            {
                _current = NewCurrent();
                channelClosed =
                    ended.Channel.IsClosed && !ended.Channel.Connection.IsClosed && !IsStopped;
            }
            next = _current.Task;
        }
        if (channelClosed)
            _ = ResumeLaterAsync(
                ended!.Channel.Connection,
                ended.Channel.CloseReason!,
                restoring: false
            );
        try
        {
            return await next.WaitAsync(_stop.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// Starts consuming again on <paramref name="connection"/> after <paramref name="reason"/>:
    /// the broker closed the channel, or with <paramref name="restoring"/> it refused the
    /// subscription after a reconnect. In that case each attempt declares the queue and its
    /// bindings again, which the broker may have refused for the same reason. While the broker
    /// refuses, it tries again with the reconnect backoff, until the subscription stops or the
    /// connection is lost. After <see cref="ClientOptions.MaxRetries"/> refused attempts, counted
    /// like the failed reconnects, it stops the subscription. Nothing awaits this task.
    /// </summary>
    internal async Task ResumeLaterAsync(
        AmqpConnection connection,
        Exception reason,
        bool restoring
    )
    {
        try
        {
            if (restoring)
                Log.SubscriptionResumeRefused(_client.Logger, Queue.Name, reason.Message);
            else
                Log.SubscriptionChannelClosed(_client.Logger, Queue.Name, reason.Message);
            for (long attempt = 1; ; attempt++)
            {
                await Task.Delay(_client.Backoff(attempt - 1), _stop.Token).ConfigureAwait(false);
                try
                {
                    await ResumeAsync(connection, restoring, _stop.Token).ConfigureAwait(false);
                    return;
                }
                catch (ChannelClosedException e)
                    when (attempt < (_client.MaxRetries ?? long.MaxValue))
                {
                    Log.SubscriptionResumeRefused(_client.Logger, Queue.Name, e.Message);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The subscription stopped meanwhile.
        }
#pragma warning disable CA1031 // Nothing awaits this task, and the worker waits for its consumer
        catch (Exception e)
#pragma warning restore CA1031
        {
            // After a connection loss, the reconnect starts the subscription again.
            if (connection.IsClosed)
                return;
            Stop(e);
            Log.SubscriptionResumeFailed(_client.Logger, e, Queue.Name);
        }
    }

    private async Task WorkerAsync()
    {
        _client.Worker.Value = this;
        Activity.Current = null;
        AmqpConsumer? consumer = null;
        while ((consumer = await NextConsumerAsync(consumer).ConfigureAwait(false)) is not null)
        {
            try
            {
                while (await consumer.Reader.WaitToReadAsync().ConfigureAwait(false))
                {
                    // After a stop, leave the rest unacked so closing the channel requeues them
                    while (!IsStopped && consumer.Reader.TryRead(out Message? message))
                    {
                        Track(message);
                        await HandleAsync(message, consumer).ConfigureAwait(false);
                    }
                    if (IsStopped)
                        return;
                }
            }
            catch (AmqpException e)
            {
                if (OnConsumerEnded(e))
                    return;
            }
            if (IsStopped)
                return;
        }
    }

    /// <summary>
    /// Returns true if the subscription is over. After a connection or channel error, the caller
    /// waits for the next consumer.
    /// </summary>
    private bool OnConsumerEnded(AmqpException error)
    {
        if (error is not ConsumerCancelledException)
            return IsStopped;
        Log.SubscriptionCancelled(_client.Logger, Queue.Name, error.Message);
        Stop(error);
        return true;
    }

    /// <summary>
    /// Keeps the stream offset of <paramref name="message"/>, from the <c>x-stream-offset</c>
    /// header that a stream adds, until the message is settled. A requeue keeps the offset as the
    /// lowest one to resume at. Warns once when the broker tracks the offset with a prefetch above
    /// 1.
    /// </summary>
    private void Track(Message message)
    {
        if (
            message.Properties.Headers?.TryGetValue("x-stream-offset", out object? header) != true
            || header is not long offset
        )
            return;
        if (Interlocked.Exchange(ref _prefetchWarning, 0) == 1)
            Log.StreamOffsetTrackingPrefetch(_client.Logger, Queue.Name, _options.Prefetch);
        if (!_resumeAtOffset)
            return;
        lock (_unsettled)
            _unsettled[message] = offset;
        message.Settling = requeue =>
        {
            lock (_unsettled)
            {
                if (!_unsettled.Remove(message))
                    return;
                if (requeue)
                    _requeued = Math.Min(_requeued ?? offset, offset);
                else
                    _settledNext = Math.Max(_settledNext ?? 0, offset + 1);
            }
        };
    }

    private async Task HandleAsync(Message message, AmqpConsumer consumer)
    {
        try
        {
            await _client
                .Codecs.DecodeAsync(
                    message,
                    _options.RpcRole,
                    _options.RpcRole == RpcRole.None ? null : Queue.Name,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A message that can't be decoded must not stop the subscription
        catch (Exception e)
#pragma warning restore CA1031
        {
            await RejectUndecodedAsync(message, consumer, e, CancellationToken.None)
                .ConfigureAwait(false);
            return;
        }
        Volatile.Write(ref _decodeFailures, 0);
        _client.CountConsumed("process");
        if (Telemetry.Processing)
        {
            await HandleTracedAsync(message).ConfigureAwait(false);
            return;
        }
        try
        {
            await _handler!(message).ConfigureAwait(false);
            if (!message.IsSettled)
                await SettleAsync(message, static m => m.AckAsync(), "ack", null)
                    .ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A failing handler must not stop the subscription
        catch (Exception e)
#pragma warning restore CA1031
        {
            await RejectFailedAsync(message, e, null).ConfigureAwait(false);
        }
    }

    private async Task HandleTracedAsync(Message message)
    {
        Activity? activity = _client.StartActivity(
            _options.RpcRole == RpcRole.Request ? ActivityKind.Server : ActivityKind.Consumer,
            "process",
            "process",
            message.Exchange,
            message.RoutingKey,
            Queue.Name,
            message.Properties
        );
        if (activity is not null)
            Telemetry.SetMessage(activity, message);
        long started = Stopwatch.GetTimestamp();
        Exception? error = null;
        try
        {
            await _handler!(message).ConfigureAwait(false);
            if (!message.IsSettled)
                await SettleAsync(message, static m => m.AckAsync(), "ack", activity)
                    .ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A failing handler must not stop the subscription
        catch (Exception e)
#pragma warning restore CA1031
        {
            error = e;
            Telemetry.Fail(activity, e);
            await RejectFailedAsync(message, e, activity).ConfigureAwait(false);
        }
        finally
        {
            activity?.Dispose();
            _client.RecordDuration(Telemetry.ProcessDuration, "process", "process", started, error);
        }
    }

    private async Task RejectFailedAsync(Message message, Exception error, Activity? activity)
    {
        await ReportAsync(message, error).ConfigureAwait(false);
        if (message.IsSettled)
            return;
        bool requeue =
            _options.RequeueOnReject && !message.Redelivered && error is not MessageDecodeException;
        await SettleAsync(
                message,
                requeue ? static m => m.RejectAsync(true) : static m => m.RejectAsync(false),
                requeue ? "requeue" : "reject",
                activity
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Rejects a message whose decode failed with <paramref name="error"/>. A message that can
    /// never be decoded is rejected without requeue. After a transient failure it waits, from
    /// <see cref="AmqpClient.DecodeRetryDelay"/> after the first failure in a row, doubling up to
    /// <see cref="AmqpClient.MaxDecodeRetryDelay"/>, and then requeues the message. The wait ends
    /// at once when the subscription stops, <paramref name="consumer"/> ends or
    /// <paramref name="cancellationToken"/> is cancelled.
    /// </summary>
    private async Task RejectUndecodedAsync(
        Message message,
        AmqpConsumer consumer,
        Exception error,
        CancellationToken cancellationToken
    )
    {
        await ReportAsync(message, error).ConfigureAwait(false);
        _client.CountDecodeError(_handler is null ? "receive" : "process", error);
        bool transient = error is not MessageDecodeException;
        if (transient)
        {
            int failures = Interlocked.Increment(ref _decodeFailures);
            TimeSpan delay = TimeSpan.FromTicks(
                Math.Min(
                    _client.DecodeRetryDelay.Ticks << Math.Min(failures - 1, 16),
                    _client.MaxDecodeRetryDelay.Ticks
                )
            );
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(
                _stop.Token,
                cancellationToken
            );
            // WhenAny ignores the cancellation
            await Task.WhenAny(Task.Delay(delay, wait.Token), consumer.Ended).ConfigureAwait(false);
        }
        try
        {
            await message.RejectAsync(transient, CancellationToken.None).ConfigureAwait(false);
            _client.CountSettled(message, transient ? "requeue" : "reject");
        }
        catch (AmqpException e)
        {
            Log.SettleFailed(_client.Logger, Queue.Name, e.Message);
        }
    }

    private async Task ReportAsync(Message message, Exception error)
    {
        Log.HandlerFailed(_client.Logger, error, Queue.Name, message.DeliveryTag);
        try
        {
            if (_options.OnError is { } onError)
                await onError(message, error).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A failing OnError must not skip the settle or stop the worker
        catch (Exception e)
#pragma warning restore CA1031
        {
            Log.OnErrorFailed(_client.Logger, e, Queue.Name);
        }
    }

    private async Task SettleAsync(
        Message message,
        Func<Message, ValueTask> settle,
        string outcome,
        Activity? activity
    )
    {
        try
        {
            await settle(message).ConfigureAwait(false);
        }
        catch (AmqpException e)
        {
            // The channel closed; the broker requeues the message and redelivers it.
            Log.SettleFailed(_client.Logger, Queue.Name, e.Message);
            return;
        }
        if (message.NoAck)
            return;
        activity?.SetTag(Telemetry.SettleOutcome, outcome);
        _client.CountSettled(message, outcome);
    }

    /// <summary>
    /// Reads decoded messages across reconnects. Used by <see cref="AmqpQueue.ConsumeAsync"/>.
    /// </summary>
    internal async IAsyncEnumerable<Message> ReadAllAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken
    )
    {
        AmqpConsumer? consumer = null;
        while (
            (
                consumer = await NextConsumerAsync(consumer)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false)
            )
                is not null
        )
        {
            while (true)
            {
                Message? message = null;
                try
                {
                    if (
                        !await consumer
                            .Reader.WaitToReadAsync(cancellationToken)
                            .ConfigureAwait(false)
                    )
                        break;
                    if (!consumer.Reader.TryRead(out message))
                        continue;
                    Track(message);
                    await _client
                        .Codecs.DecodeAsync(
                            message,
                            _options.RpcRole,
                            _options.RpcRole == RpcRole.None ? null : Queue.Name,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception e)
                    when (message is not null
                        && (
                            e is not OperationCanceledException
                            || !cancellationToken.IsCancellationRequested
                        )
                    )
                {
                    await RejectUndecodedAsync(message, consumer, e, cancellationToken)
                        .ConfigureAwait(false);
                    continue;
                }
                catch (AmqpException e)
                {
                    if (e is ConsumerCancelledException)
                    {
                        OnConsumerEnded(e);
                        throw;
                    }
                    if (OnConsumerEnded(e))
                        yield break;
                    break;
                }
                Volatile.Write(ref _decodeFailures, 0);
                _client.CountConsumed("receive");
                yield return message;
            }
        }
    }

    /// <summary>
    /// Cancels the consumer, waits for running handlers, then closes the channel.
    /// </summary>
    /// <remarks>
    /// Inside the handler it returns without waiting. The subscription then stops when the handler
    /// returns, and the handler's message is still acked.
    /// </remarks>
    /// <returns>A task that completes when the subscription has stopped.</returns>
    public async Task CancelAsync()
    {
        Stop(null);
        // WhenAny ignores the failure, which goes to Completion
        if (_client.Worker.Value != this)
            await Task.WhenAny(_completion.Task).ConfigureAwait(false);
    }

    /// <summary>Cancels the subscription like <see cref="CancelAsync"/>.</summary>
    /// <returns>A task that completes when the subscription has stopped.</returns>
    public ValueTask DisposeAsync() => new(CancelAsync());

    /// <summary>
    /// Requests the stop and returns. <see cref="Completion"/> completes when it is done.
    /// </summary>
    internal void Stop(Exception? error)
    {
        _client.Unregister(this);
        if (Interlocked.Exchange(ref _stopped, 1) == 1)
            return;
        _stop.Cancel(); // Wakes workers waiting for a reconnect; running handlers finish first
        _ = FinishAsync(error);
    }

    private async Task FinishAsync(Exception? error)
    {
        try
        {
            Task<AmqpConsumer> current;
            lock (_lock)
                current = _current.Task;
            if (current.IsCompletedSuccessfully)
            {
                AmqpConsumer consumer = current.Result;
                await consumer.DisposeAsync().ConfigureAwait(false);
                await _workers.ConfigureAwait(false);
                await consumer.Channel.DisposeAsync().ConfigureAwait(false);
            }
            await _workers.ConfigureAwait(false);
        }
        finally
        {
            _client.Topology.Finished(this);
            if (error is null)
                _completion.TrySetResult();
            else
                _completion.TrySetException(error);
        }
    }
}
