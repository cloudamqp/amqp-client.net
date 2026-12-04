using System;
using System.Net.Http.Headers;
using System.Text;

namespace CloudAMQP.Amqp.Tests;

internal static class Broker
{
    public static string Uri =>
        Environment.GetEnvironmentVariable("AMQP_URL") ?? "amqp://guest:guest@localhost:5672/";

    public static System.Uri MgmtUri =>
        new(Environment.GetEnvironmentVariable("AMQP_MGMT_URL") ?? "http://localhost:15672/");

    /// <summary>The vhost in <see cref="Uri"/>, escaped for a management API path.</summary>
    public static string MgmtVhost =>
        System.Uri.EscapeDataString(ConnectionOptions.Parse(Uri).VirtualHost);

    /// <summary>Basic authentication for the management API, as the user in <see cref="Uri"/>.</summary>
    public static AuthenticationHeaderValue MgmtAuthorization
    {
        get
        {
            ConnectionOptions broker = ConnectionOptions.Parse(Uri);
            return new AuthenticationHeaderValue(
                "Basic",
                Convert.ToBase64String(Encoding.UTF8.GetBytes($"{broker.User}:{broker.Password}"))
            );
        }
    }

    public static string Name(string prefix) => $"dotnet-test-{prefix}-{Guid.NewGuid():N}";
}
