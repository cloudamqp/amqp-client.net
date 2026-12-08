using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

internal static class AbandonedTasks
{
    /// <summary>
    /// Observes a fault of <paramref name="task"/>, now or later, for a task that nobody may await
    /// any more. Else the fault is reported to <see cref="TaskScheduler.UnobservedTaskException"/>
    /// when the task is collected.
    /// </summary>
    public static void ObserveFault(this Task task)
    {
        if (!task.IsCompletedSuccessfully)
            _ = task.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
    }
}
