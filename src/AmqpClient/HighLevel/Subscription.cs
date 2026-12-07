using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>
/// A consumer created by <see cref="AmqpClient.SubscribeAsync"/>. It runs on its own channel and
/// starts again on the new connection after a reconnect, or on a new channel when its channel
/// closes.
/// </summary>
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

    internal Subscription(
        AmqpClient client,
        AmqpQueue queue,
        Func<Message, Task>? handler,
        SubscribeOptions options
    )
    {
        _client = client;
        Queue = queue;
        _handler = handler;
        _options = options with { Arguments = FieldTable.Copy(options.Arguments) };
    }

    /// <summary>The queue consumed from.</summary>
    public AmqpQueue Queue { get; }

    /// <summary>Consumer tag of the current consumer, or null while disconnected.</summary>
    public string? ConsumerTag =>
        _current.Task.IsCompletedSuccessfully ? _current.Task.Result.Tag : null;

    /// <summary>
    /// True after <see cref="CancelAsync"/> or <see cref="AmqpClient.StopAsync"/>, when the broker
    /// cancelled the consumer, or when the client gave up reconnecting.
    /// </summary>
    public bool IsStopped => Volatile.Read(ref _stopped) == 1;

    /// <summary>
    /// Completes when the subscription stops. Faults with <see cref="ConsumerCancelledException"/>
    /// if the broker cancelled it, for example because the queue was deleted, with
    /// <see cref="ChannelClosedException"/> if it could not start again after a reconnect, and with
    /// <see cref="ConnectionClosedException"/> if the client gave up reconnecting.
    /// </summary>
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

    /// <summary>Starts consuming on <paramref name="connection"/>, on a new channel.</summary>
    internal async Task ResumeAsync(AmqpConnection connection, CancellationToken cancellationToken)
    {
        AmqpChannel channel = await connection
            .OpenChannelAsync(cancellationToken)
            .ConfigureAwait(false);
        try
        {
            await channel
                .BasicQosAsync(_options.Prefetch, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            AmqpConsumer consumer = await channel
                .BasicConsumeAsync(
                    Queue.Name,
                    _options.NoAck,
                    _options.Exclusive,
                    _options.ConsumerTag,
                    _options.Arguments,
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
        catch (Exception e)
        {
            await channel.DisposeAsync().ConfigureAwait(false);
            if (e is ChannelClosedException)
                Stop(e); // The queue is gone or locked; retrying won't help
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
            _ = ResumeOnNewChannelAsync(ended!.Channel);
        try
        {
            return await next.WaitAsync(_stop.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return null;
        }
    }

    private async Task ResumeOnNewChannelAsync(AmqpChannel closed)
    {
        try
        {
            Log.SubscriptionChannelClosed(_client.Logger, Queue.Name, closed.CloseReason!.Message);
            await Task.Delay(_client.ReconnectDelay, _stop.Token).ConfigureAwait(false);
            await ResumeAsync(closed.Connection, _stop.Token).ConfigureAwait(false);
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
            if (closed.Connection.IsClosed)
                return;
            Stop(e);
            Log.SubscriptionResumeFailed(_client.Logger, e, Queue.Name);
        }
    }

    private async Task WorkerAsync()
    {
        _client.Worker.Value = this;
        AmqpConsumer? consumer = null;
        while ((consumer = await NextConsumerAsync(consumer).ConfigureAwait(false)) is not null)
        {
            try
            {
                while (await consumer.Reader.WaitToReadAsync().ConfigureAwait(false))
                {
                    // After a stop, leave the rest unacked so closing the channel requeues them
                    while (!IsStopped && consumer.Reader.TryRead(out Message? message))
                        await HandleAsync(message).ConfigureAwait(false);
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

    private async Task HandleAsync(Message message)
    {
        try
        {
            await _client.Codecs.DecodeAsync(message, CancellationToken.None).ConfigureAwait(false);
        }
        catch (MessageDecodeException e)
        {
            // Retrying won't help, so don't requeue: dead-letter or drop it.
            Report(message, e);
            await SettleAsync(message.RejectAsync(requeue: false)).ConfigureAwait(false);
            return;
        }
        try
        {
            await _handler!(message).ConfigureAwait(false);
            await SettleAsync(message.AckAsync()).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // A failing handler must not stop the subscription
        catch (Exception e)
#pragma warning restore CA1031
        {
            Report(message, e);
            bool requeue =
                _options.RequeueOnReject && !message.Redelivered && e is not MessageDecodeException;
            await SettleAsync(message.RejectAsync(requeue)).ConfigureAwait(false);
        }
    }

    private void Report(Message message, Exception error)
    {
        Log.HandlerFailed(_client.Logger, error, Queue.Name, message.DeliveryTag);
        try
        {
            _options.OnError?.Invoke(message, error);
        }
#pragma warning disable CA1031 // A failing OnError must not skip the settle or stop the worker
        catch (Exception e)
#pragma warning restore CA1031
        {
            Log.OnErrorFailed(_client.Logger, e, Queue.Name);
        }
    }

    private async Task SettleAsync(ValueTask settle)
    {
        try
        {
            await settle.ConfigureAwait(false);
        }
        catch (AmqpException e)
        {
            // The channel closed; the broker requeues the message and redelivers it.
            Log.SettleFailed(_client.Logger, Queue.Name, e.Message);
        }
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
                    await _client
                        .Codecs.DecodeAsync(message, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (MessageDecodeException e)
                {
                    Report(message!, e);
                    await SettleAsync(message!.RejectAsync(requeue: false, CancellationToken.None))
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
                yield return message;
            }
        }
    }

    /// <summary>
    /// Cancels the consumer, waits for running handlers, then closes the channel. Inside the
    /// handler it returns without waiting: the subscription stops when the handler returns, and
    /// the handler's message is still acked.
    /// </summary>
    public async Task CancelAsync()
    {
        Stop(null);
        // WhenAny ignores the failure, which goes to Completion
        if (_client.Worker.Value != this)
            await Task.WhenAny(_completion.Task).ConfigureAwait(false);
    }

    /// <summary>Cancels the subscription.</summary>
    public ValueTask DisposeAsync() => new(CancelAsync());

    /// <summary>
    /// Requests the stop and returns. <see cref="Completion"/> completes when it is done.
    /// </summary>
    internal void Stop(Exception? error)
    {
        if (Interlocked.Exchange(ref _stopped, 1) == 1)
            return;
        _client.Unregister(this);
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
            if (error is null)
                _completion.TrySetResult();
            else
                _completion.TrySetException(error);
        }
    }
}
