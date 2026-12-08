using System.Collections.Concurrent;

namespace CloudAMQP.Amqp.Tests.Support;

internal static class Unobserved
{
    /// <summary>
    /// Runs <paramref name="scenario"/>, collects its garbage and returns the exceptions that
    /// <see cref="TaskScheduler.UnobservedTaskException"/> reported meanwhile. The event is process
    /// wide, so the caller picks out its own. The scenario must not leave anything it created
    /// reachable.
    /// </summary>
    public static async Task<List<Exception>> CollectAsync(Func<Task> scenario)
    {
        var unobserved = new ConcurrentQueue<AggregateException>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e) =>
            unobserved.Enqueue(e.Exception);
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await scenario();
            // A task can fault on the thread pool after the scenario has returned
            for (int i = 0; i < 5; i++)
            {
                await Task.Delay(20);
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
        return [.. unobserved.SelectMany(e => e.InnerExceptions)];
    }
}
