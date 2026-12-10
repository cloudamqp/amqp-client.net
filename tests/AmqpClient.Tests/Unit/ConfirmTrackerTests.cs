using System.Reflection;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class ConfirmTrackerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ConfirmTracker Tracker, ConfirmWaiter[] Waiters) WithWaiters(int count)
    {
        var tracker = new ConfirmTracker();
        var waiters = new ConfirmWaiter[count];
        for (int i = 0; i < count; i++)
        {
            waiters[i] = new ConfirmWaiter(tracker);
            Assert.Equal((ulong)i + 1, tracker.Register(waiters[i]));
        }
        return (tracker, waiters);
    }

    [Fact]
    public async Task Single_ack_settles_only_that_publish()
    {
        var (tracker, w) = WithWaiters(2);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.True(await w[0].Task);
        Assert.False(w[1].Task.IsCompleted);
        Assert.Equal(1, tracker.Outstanding);
    }

    [Fact]
    public async Task Multiple_ack_settles_every_publish_up_to_the_tag()
    {
        var (tracker, w) = WithWaiters(4);
        tracker.Settle(3, multiple: true, ack: true);
        Assert.True(await w[0].Task);
        Assert.True(await w[1].Task);
        Assert.True(await w[2].Task);
        Assert.False(w[3].Task.IsCompleted);
        Assert.Equal(1, tracker.Outstanding);
    }

    [Fact]
    public async Task Nack_gives_the_waiter_false()
    {
        var (tracker, w) = WithWaiters(2);
        tracker.Settle(2, multiple: true, ack: false);
        Assert.False(await w[0].Task);
        Assert.False(await w[1].Task);
    }

    [Fact]
    public async Task Out_of_order_acks_settle_the_right_waiters()
    {
        var (tracker, w) = WithWaiters(3);
        ValueTask<bool> all = tracker.WaitForAllAsync(Ct);
        tracker.Settle(3, multiple: false, ack: true);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.True(await w[0].Task);
        Assert.True(await w[2].Task);
        Assert.False(w[1].Task.IsCompleted);
        Assert.False(all.IsCompleted);
        tracker.Settle(2, multiple: false, ack: false);
        Assert.False(await w[1].Task);
        Assert.True(await all);
        Assert.Equal(0, tracker.Outstanding);
    }

    [Fact]
    public async Task Multiple_ack_after_out_of_order_ack_skips_the_settled_tag()
    {
        var (tracker, w) = WithWaiters(3);
        tracker.Settle(2, multiple: false, ack: true);
        tracker.Settle(3, multiple: true, ack: true);
        Assert.True(await w[0].Task);
        Assert.True(await w[1].Task);
        Assert.True(await w[2].Task);
        Assert.Equal(0, tracker.Outstanding);
    }

    [Fact]
    public async Task Multiple_ack_covers_publishes_without_a_waiter()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        tracker.Register(null);
        var waiter = new ConfirmWaiter(tracker);
        tracker.Register(waiter);
        tracker.Settle(3, multiple: true, ack: true);
        Assert.True(await waiter.Task);
        Assert.Equal(0, tracker.Outstanding);
        Assert.True(await tracker.WaitForAllAsync(Ct));
    }

    [Fact]
    public async Task Wait_for_all_completes_at_once_when_nothing_is_outstanding()
    {
        var tracker = new ConfirmTracker();
        ValueTask<bool> all = tracker.WaitForAllAsync(Ct);
        Assert.True(all.IsCompleted);
        Assert.True(await all);
    }

    [Fact]
    public async Task Wait_for_all_is_true_when_every_publish_is_acked()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        tracker.Register(null);
        ValueTask<bool> all = tracker.WaitForAllAsync(Ct);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.False(all.IsCompleted);
        tracker.Settle(2, multiple: false, ack: true);
        Assert.True(await all);
    }

    [Fact]
    public async Task Wait_for_all_is_false_when_a_publish_without_waiter_was_nacked()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        tracker.Register(null);
        tracker.Settle(1, multiple: false, ack: false);
        ValueTask<bool> all = tracker.WaitForAllAsync(Ct);
        tracker.Settle(2, multiple: false, ack: true);
        Assert.False(await all);
    }

    [Fact]
    public async Task Wait_for_all_ignores_nacks_already_reported_to_a_waiter()
    {
        var (tracker, w) = WithWaiters(1);
        tracker.Settle(1, multiple: false, ack: false);
        Assert.False(await w[0].Task);
        Assert.True(await tracker.WaitForAllAsync(Ct));
    }

    [Fact]
    public async Task A_nack_is_reported_by_one_barrier_only()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        tracker.Settle(1, multiple: false, ack: false);
        Assert.False(await tracker.WaitForAllAsync(Ct));
        tracker.Register(null);
        ValueTask<bool> second = tracker.WaitForAllAsync(Ct);
        tracker.Settle(2, multiple: false, ack: true);
        Assert.True(await second);
    }

    [Fact]
    public async Task Overlapping_barriers_each_see_nacks_in_their_own_range()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        ValueTask<bool> first = tracker.WaitForAllAsync(Ct);
        tracker.Register(null);
        ValueTask<bool> second = tracker.WaitForAllAsync(Ct);
        tracker.Settle(2, multiple: false, ack: false);
        Assert.False(first.IsCompleted);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.True(await first);
        Assert.False(await second);
    }

    [Fact]
    public async Task Overlapping_barriers_both_see_a_nack_that_both_cover()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        ValueTask<bool> first = tracker.WaitForAllAsync(Ct);
        tracker.Register(null);
        ValueTask<bool> second = tracker.WaitForAllAsync(Ct);
        tracker.Settle(1, multiple: false, ack: false);
        Assert.False(await first);
        Assert.False(second.IsCompleted);
        tracker.Settle(2, multiple: false, ack: true);
        Assert.False(await second);
        Assert.True(await tracker.WaitForAllAsync(Ct));
    }

    [Fact]
    public async Task A_nack_is_not_lost_when_an_earlier_wait_was_canceled()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        ValueTask<bool> abandoned = tracker.WaitForAllAsync(cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);
        tracker.Settle(1, multiple: false, ack: false);
        Assert.False(await tracker.WaitForAllAsync(Ct));
        Assert.True(await tracker.WaitForAllAsync(Ct));
    }

    [Fact]
    public async Task A_close_after_a_canceled_wait_leaves_no_unobserved_exception()
    {
        var closed = new ChannelClosedException("closed");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            var tracker = new ConfirmTracker();
            tracker.Register(null);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            ValueTask<bool> abandoned = tracker.WaitForAllAsync(cts.Token);
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);
            tracker.Close(closed);
        });

        Assert.DoesNotContain(unobserved, e => e.InnerException == closed);
    }

    [Fact]
    public async Task A_nack_is_not_lost_when_the_wait_is_canceled_after_the_nack()
    {
        var tracker = new ConfirmTracker();
        tracker.Register(null);
        tracker.Register(null);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        ValueTask<bool> abandoned = tracker.WaitForAllAsync(cts.Token);
        tracker.Settle(1, multiple: false, ack: false);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);
        ValueTask<bool> next = tracker.WaitForAllAsync(Ct);
        Assert.False(next.IsCompleted);
        tracker.Settle(2, multiple: false, ack: true);
        Assert.False(await next);
        Assert.True(await tracker.WaitForAllAsync(Ct));
    }

    [Fact]
    public async Task Reported_nacks_are_dropped_while_waits_overlap()
    {
        var tracker = new ConfirmTracker();
        var nacked =
            (List<ulong>)
                typeof(ConfirmTracker)
                    .GetField("_nacked", BindingFlags.NonPublic | BindingFlags.Instance)!
                    .GetValue(tracker)!;
        tracker.Register(null);
        ValueTask<bool> wait = tracker.WaitForAllAsync(Ct);
        for (ulong seq = 1; seq <= 10; seq++)
        {
            tracker.Register(null);
            ValueTask<bool> next = tracker.WaitForAllAsync(Ct);
            tracker.Settle(seq, multiple: false, ack: false);
            Assert.False(await wait);
            Assert.Equal([seq], nacked);
            wait = next;
        }
    }

    [Fact]
    public async Task A_close_gives_a_returned_publish_its_return()
    {
        var tracker = new ConfirmTracker();
        var returned = new ConfirmWaiter(tracker);
        tracker.Register(returned, ("", "q"));
        var other = new ConfirmWaiter(tracker);
        tracker.Register(other, ("", "r"));

        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Close(new ChannelClosedException(1, 404, "NOT_FOUND", 60, 40));

        var error = await Assert.ThrowsAsync<PublishReturnedException>(async () =>
            await returned.Task
        );
        Assert.Equal(312, error.ReplyCode);
        await Assert.ThrowsAsync<ChannelClosedException>(async () => await other.Task);
    }

    [Fact]
    public async Task Close_tells_each_waiter_how_many_publishes_were_unconfirmed()
    {
        var (tracker, w) = WithWaiters(3);
        tracker.Register(null);
        tracker.Settle(1, multiple: false, ack: true);

        tracker.Close(new ChannelClosedException(1, 404, "NOT_FOUND", 60, 40));

        Assert.True(await w[0].Task);
        foreach (ConfirmWaiter waiter in w[1..])
        {
            var error = await Assert.ThrowsAsync<ChannelClosedException>(async () =>
                await waiter.Task
            );
            Assert.Equal(404, error.ReplyCode);
            Assert.Equal(3, error.UnconfirmedPublishes);
        }
        var late = Assert.Throws<ChannelClosedException>(() => tracker.Register(null));
        Assert.Equal(0, late.UnconfirmedPublishes);
    }

    [Fact]
    public async Task Close_fails_waiters_and_barriers_and_later_calls_throw()
    {
        var (tracker, w) = WithWaiters(2);
        ValueTask<bool> all = tracker.WaitForAllAsync(Ct);
        tracker.Close(new IOException("socket gone"));

        var error = await Assert.ThrowsAsync<ConnectionClosedException>(async () =>
            await w[0].Task
        );
        Assert.Contains("socket gone", error.Message, StringComparison.Ordinal);
        await Assert.ThrowsAsync<ConnectionClosedException>(async () => await w[1].Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(async () => await all);
        Assert.Throws<ConnectionClosedException>(() => tracker.Register(null));
        await Assert.ThrowsAsync<ConnectionClosedException>(async () =>
            await tracker.WaitForAllAsync(Ct)
        );
        Assert.Equal(0, tracker.Outstanding);
        tracker.Close(new IOException("second close is ignored"));
    }

    [Fact]
    public async Task Waiter_returns_to_the_pool_after_its_result_is_read()
    {
        var tracker = new ConfirmTracker();
        ConfirmWaiter waiter = tracker.RentWaiter();
        tracker.Register(waiter);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.True(await waiter.Task);

        Assert.Same(waiter, tracker.RentWaiter());
        tracker.Register(waiter);
        ValueTask<bool> second = waiter.Task;
        Assert.False(second.IsCompleted);
        tracker.Settle(2, multiple: false, ack: false);
        Assert.False(await second);
    }

    [Fact]
    public async Task Barrier_waiter_is_pooled_too()
    {
        var tracker = new ConfirmTracker();
        Assert.True(await tracker.WaitForAllAsync(Ct));
        ConfirmWaiter reused = tracker.RentWaiter();
        tracker.Register(reused);
        tracker.Settle(1, multiple: false, ack: true);
        Assert.True(await reused.Task);
    }

    [Fact]
    public void LostError_counts_only_publishes_without_a_waiter()
    {
        var (withWaiter, _) = WithWaiters(1);
        withWaiter.Close(new ConnectionClosedException("gone"));
        Assert.Null(withWaiter.LostError);

        var forget = new ConfirmTracker();
        forget.Register(null);
        forget.Close(new ConnectionClosedException("gone"));
        Assert.IsType<ConnectionClosedException>(forget.LostError);
    }

    [Fact]
    public async Task LostError_counts_a_nack_that_no_wait_has_returned()
    {
        var unreported = new ConfirmTracker();
        unreported.Register(null);
        unreported.Settle(1, multiple: false, ack: false);
        unreported.Close(new ConnectionClosedException("gone"));
        Assert.IsType<ConnectionClosedException>(unreported.LostError);

        var reported = new ConfirmTracker();
        reported.Register(null);
        reported.Settle(1, multiple: false, ack: false);
        Assert.False(await reported.WaitForAllAsync(Ct));
        reported.Close(new ConnectionClosedException("gone"));
        Assert.Null(reported.LostError);
    }

    [Fact]
    public async Task A_return_fails_the_only_unconfirmed_mandatory_publish_with_its_key()
    {
        var (tracker, w) = WithWaiters(1);
        var mandatory = new ConfirmWaiter(tracker);
        tracker.Register(mandatory, ("amq.direct", "a"));
        var other = new ConfirmWaiter(tracker);
        tracker.Register(other, ("amq.direct", "b"));

        tracker.Return(312, "NO_ROUTE", "amq.direct", "a");
        tracker.Settle(3, multiple: true, ack: true);

        Assert.True(await w[0].Task);
        var e = await Assert.ThrowsAsync<PublishReturnedException>(async () =>
            await mandatory.Task
        );
        Assert.Equal(
            (312, "NO_ROUTE", "amq.direct", "a"),
            (e.ReplyCode, e.ReplyText, e.Exchange, e.RoutingKey)
        );
        Assert.True(await other.Task);
    }

    [Fact]
    public async Task A_return_that_2_unconfirmed_publishes_can_match_fails_neither()
    {
        var tracker = new ConfirmTracker();
        var first = new ConfirmWaiter(tracker);
        tracker.Register(first, ("", "q"));
        var second = new ConfirmWaiter(tracker);
        tracker.Register(second, ("", "q"));

        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Settle(2, multiple: true, ack: true);
        var third = new ConfirmWaiter(tracker);
        tracker.Register(third, ("", "q"));
        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Settle(3, multiple: false, ack: true);

        Assert.True(await first.Task);
        Assert.True(await second.Task);
        await Assert.ThrowsAsync<PublishReturnedException>(async () => await third.Task);
    }

    [Fact]
    public async Task A_return_fails_the_publish_that_is_left_after_the_others_with_its_key_are_acked()
    {
        var tracker = new ConfirmTracker();
        var first = new ConfirmWaiter(tracker);
        tracker.Register(first, ("", "q"));
        var second = new ConfirmWaiter(tracker);
        tracker.Register(second, ("", "q"));
        var third = new ConfirmWaiter(tracker);
        tracker.Register(third, ("", "q"));

        tracker.Settle(1, multiple: false, ack: true);
        tracker.Settle(3, multiple: false, ack: true);
        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Settle(2, multiple: false, ack: true);

        Assert.True(await first.Task);
        Assert.True(await third.Task);
        await Assert.ThrowsAsync<PublishReturnedException>(async () => await second.Task);
    }

    [Fact]
    public async Task A_key_is_matched_again_after_a_matched_return()
    {
        var tracker = new ConfirmTracker();
        var first = new ConfirmWaiter(tracker);
        tracker.Register(first, ("", "q"));
        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Settle(1, multiple: false, ack: true);
        await Assert.ThrowsAsync<PublishReturnedException>(async () => await first.Task);

        var second = new ConfirmWaiter(tracker);
        tracker.Register(second, ("", "q"));
        tracker.Return(312, "NO_ROUTE", "", "q");
        tracker.Settle(2, multiple: false, ack: true);
        await Assert.ThrowsAsync<PublishReturnedException>(async () => await second.Task);
    }

    [Fact]
    public async Task A_multiple_ack_past_the_last_publish_settles_what_is_pending()
    {
        var (tracker, w) = WithWaiters(2);

        await Task.Run(
                () => tracker.Settle(ulong.MaxValue, multiple: true, ack: true),
                TestContext.Current.CancellationToken
            )
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.True(await w[0].Task);
        Assert.True(await w[1].Task);
        Assert.Equal(0, tracker.Outstanding);
    }
}
