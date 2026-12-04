using System;

namespace CloudAMQP.Amqp.Tests;

internal static class Broker
{
    public static string Uri =>
        Environment.GetEnvironmentVariable("AMQP_URL") ?? "amqp://guest:guest@localhost:5672/";

    public static string Name(string prefix) => $"dotnet-test-{prefix}-{Guid.NewGuid():N}";
}
