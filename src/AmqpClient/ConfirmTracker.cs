using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace CloudAMQP.Amqp;

/// <summary>
/// Tracks publisher confirms on one channel. Sequence numbers are assigned under the connection
/// write lock, so they match the order the broker sees the publishes.
/// </summary>
internal sealed class ConfirmTracker
{
    private readonly object _lock = new();
    private readonly Dictionary<ulong, ConfirmWaiter?> _pending = [];
    private readonly List<Barrier> _barriers = [];
    private readonly List<ulong> _nacked = [];
    private readonly Dictionary<ulong, (string Exchange, string RoutingKey)> _mandatory = [];

    // The publishes in _mandatory per exchange and routing key: how many, and the XOR of their
    // sequence numbers, which is the sequence number of the only one when there is 1
    private readonly Dictionary<
        (string Exchange, string RoutingKey),
        (int Count, ulong Xor)
    > _unmatched = [];
    private readonly Dictionary<ulong, PublishReturnedException> _returned = [];
    private readonly ConcurrentQueue<ConfirmWaiter> _pool = new();
    private ulong _nextSeq = 1;
    private ulong _lowestUnconfirmed = 1;
    private ulong _reportedUpTo;
    private Exception? _closed;
    private bool _lostOnClose;

    private readonly record struct Barrier(ulong From, ulong UpTo, ConfirmWaiter Waiter);

    /// <summary>
    /// The close reason if the channel closed with unconfirmed publishes that have no waiter, or
    /// with a nack that no wait has returned.
    /// </summary>
    public Exception? LostError
    {
        get
        {
            lock (_lock)
                return
                    _closed is not null
                    && (_lostOnClose || _nacked.Exists(seq => seq > _reportedUpTo))
                    ? AmqpChannel.ClosedError(_closed)
                    : null;
        }
    }

    /// <summary>Number of publishes not yet confirmed.</summary>
    public int Outstanding
    {
        get
        {
            lock (_lock)
                return _pending.Count;
        }
    }

    /// <summary>
    /// Assigns the next sequence number. Call under the connection write lock, right before
    /// committing the frames. Give the exchange and routing key of a mandatory publish, so that
    /// <see cref="Return"/> can find it.
    /// </summary>
    public ulong Register(
        ConfirmWaiter? waiter,
        (string Exchange, string RoutingKey)? mandatory = null
    )
    {
        lock (_lock)
        {
            if (_closed is not null)
                throw AmqpChannel.ClosedError(_closed);
            ulong seq = _nextSeq++;
            _pending[seq] = waiter;
            if (mandatory is { } publish)
            {
                _mandatory[seq] = publish;
                ref (int Count, ulong Xor) unmatched =
                    ref CollectionsMarshal.GetValueRefOrAddDefault(_unmatched, publish, out _);
                unmatched = (unmatched.Count + 1, unmatched.Xor ^ seq);
            }
            return seq;
        }
    }

    /// <summary>
    /// Handles basic.return. The broker sends it before the confirm of the same publish, with the
    /// exchange and routing key of that publish, so it belongs to an unconfirmed mandatory publish
    /// with both. If exactly 1 such publish is not matched to an earlier return yet, its waiter
    /// gets a <see cref="PublishReturnedException"/> on the ack. Else the publish is not known.
    /// </summary>
    public void Return(ushort replyCode, string replyText, string exchange, string routingKey)
    {
        lock (_lock)
        {
            if (
                !_unmatched.TryGetValue(
                    (exchange, routingKey),
                    out (int Count, ulong Xor) unmatched
                )
                || unmatched.Count != 1
            )
                return;
            ulong match = unmatched.Xor;
            _unmatched.Remove((exchange, routingKey));
            _mandatory.Remove(match);
            _returned[match] = new PublishReturnedException(
                replyCode,
                replyText,
                exchange,
                routingKey
            );
        }
    }

    public ConfirmWaiter RentWaiter() =>
        _pool.TryDequeue(out ConfirmWaiter? waiter) ? waiter : new ConfirmWaiter(this);

    internal void ReturnWaiter(ConfirmWaiter waiter)
    {
        if (_pool.Count < 1024)
            _pool.Enqueue(waiter);
    }

    /// <summary>Handles basic.ack or basic.nack from the broker.</summary>
    public void Settle(ulong tag, bool multiple, bool ack)
    {
        lock (_lock)
        {
            if (multiple)
            {
                // Capped at the last publish, so a bad tag can't make this loop run forever
                ulong upTo = Math.Min(tag, _nextSeq - 1);
                for (ulong seq = _lowestUnconfirmed; seq <= upTo; seq++)
                    SettleOne(seq, ack);
            }
            else
            {
                SettleOne(tag, ack);
            }
            while (_lowestUnconfirmed < _nextSeq && !_pending.ContainsKey(_lowestUnconfirmed))
                _lowestUnconfirmed++;
            CompleteBarriers();
        }
    }

    private void SettleOne(ulong seq, bool ack)
    {
        if (!_pending.Remove(seq, out ConfirmWaiter? waiter))
            return;
        if (_mandatory.Remove(seq, out (string Exchange, string RoutingKey) key))
        {
            ref (int Count, ulong Xor) unmatched = ref CollectionsMarshal.GetValueRefOrNullRef(
                _unmatched,
                key
            );
            if (unmatched.Count == 1)
                _unmatched.Remove(key);
            else
                unmatched = (unmatched.Count - 1, unmatched.Xor ^ seq);
        }
        if (_returned.Remove(seq, out PublishReturnedException? returned) && ack)
            waiter?.SetException(returned);
        else if (waiter is not null)
            waiter.SetResult(ack);
        else if (!ack)
            _nacked.Add(seq);
    }

    /// <summary>
    /// Waits until every publish so far is confirmed. False if a publish without its own waiter was
    /// nacked and no earlier call returned false for it. A canceled call returns nothing, so the
    /// next call reports the nack.
    /// </summary>
    public async ValueTask<bool> WaitForAllAsync(CancellationToken cancellationToken)
    {
        Barrier barrier;
        lock (_lock)
        {
            if (_closed is not null)
                throw AmqpChannel.ClosedError(_closed);
            barrier = new Barrier(_reportedUpTo, _nextSeq - 1, RentWaiter());
            _barriers.Add(barrier);
            CompleteBarriers();
        }
        Task<bool> wait = barrier.Waiter.Task.AsTask();
        bool allAcked;
        try
        {
            allAcked = await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            wait.ObserveFault();
        }
        lock (_lock)
        {
            _reportedUpTo = Math.Max(_reportedUpTo, barrier.UpTo);
            ulong keep = _reportedUpTo;
            foreach (Barrier pending in _barriers)
                keep = Math.Min(keep, pending.From);
            _nacked.RemoveAll(seq => seq <= keep);
        }
        return allAcked;
    }

    private void CompleteBarriers()
    {
        for (int i = _barriers.Count - 1; i >= 0; i--)
        {
            Barrier barrier = _barriers[i];
            if (barrier.UpTo >= _lowestUnconfirmed)
                continue;
            _barriers.RemoveAt(i);
            barrier.Waiter.SetResult(
                !_nacked.Exists(seq => seq > barrier.From && seq <= barrier.UpTo)
            );
        }
    }

    /// <summary>Fails every waiter. Later registrations throw.</summary>
    public void Close(Exception reason)
    {
        lock (_lock)
        {
            if (_closed is not null)
                return;
            _closed = reason;
            // A publish with a waiter gets its return or the close as its own exception
            _lostOnClose = _pending.ContainsValue(null);
            foreach ((ulong seq, ConfirmWaiter? waiter) in _pending)
                waiter?.SetException(
                    _returned.TryGetValue(seq, out PublishReturnedException? returned)
                        ? returned
                        : AmqpChannel.ClosedError(reason, _pending.Count)
                );
            foreach (Barrier barrier in _barriers)
                barrier.Waiter.SetException(AmqpChannel.ClosedError(reason));
            _pending.Clear();
            _barriers.Clear();
            _mandatory.Clear();
            _unmatched.Clear();
            _returned.Clear();
        }
    }
}

/// <summary>
/// A reusable awaitable for one confirm. Returned to the pool after its result is read.
/// </summary>
internal sealed class ConfirmWaiter(ConfirmTracker owner) : IValueTaskSource<bool>
{
    private ManualResetValueTaskSourceCore<bool> _core = new()
    {
        RunContinuationsAsynchronously = true,
    };

    public ValueTask<bool> Task => new(this, _core.Version);

    public void SetResult(bool ack) => _core.SetResult(ack);

    public void SetException(Exception error) => _core.SetException(error);

    public bool GetResult(short token)
    {
        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            _core.Reset();
            owner.ReturnWaiter(this);
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags
    ) => _core.OnCompleted(continuation, state, token, flags);
}
