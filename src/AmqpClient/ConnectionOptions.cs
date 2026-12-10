using System;
using System.Globalization;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;

namespace CloudAMQP.Amqp;

/// <summary>Settings for an AMQP connection.</summary>
/// <remarks>
/// Create the settings from a URI with <see cref="Parse"/>. Then change properties with a
/// <c>with</c> expression.
/// </remarks>
public sealed record ConnectionOptions
{
    private readonly int? _port;

    /// <summary>Broker host name.</summary>
    public string Host { get; init; } = "localhost";

    /// <summary>
    /// Broker port. When not set, it is 5671 with <see cref="Tls"/> and 5672 without.
    /// </summary>
    /// <remarks>
    /// A port that is not set follows <see cref="Tls"/>, also when <see cref="Tls"/> changes later
    /// in a <c>with</c> expression. A port that is set stays.
    /// </remarks>
    public int Port
    {
        get => _port ?? (Tls ? 5671 : 5672);
        init => _port = value;
    }

    /// <summary>Use TLS. Set by the <c>amqps</c> scheme.</summary>
    public bool Tls { get; init; }

    /// <summary>User name for PLAIN authentication.</summary>
    public string User { get; init; } = "guest";

    /// <summary>Password for PLAIN authentication.</summary>
    public string Password { get; init; } = "guest";

    /// <summary>Virtual host.</summary>
    public string VirtualHost { get; init; } = "/";

    /// <summary>
    /// Heartbeat interval. Null uses the broker's value. Zero turns heartbeats off.
    /// </summary>
    /// <remarks>Must be whole seconds, at most 65535.</remarks>
    public TimeSpan? Heartbeat { get; init; }

    /// <summary>Maximum frame size in bytes. The broker can lower it. Minimum 4096.</summary>
    public int FrameMax { get; init; } = 131_072;

    /// <summary>Maximum number of channels. The broker can lower it.</summary>
    public int ChannelMax { get; init; } = 2048;

    /// <summary>
    /// Connection name shown in the broker management UI. Defaults to the process name.
    /// </summary>
    public string? ConnectionName { get; init; }

    /// <summary>Verify the broker's TLS certificate and host name.</summary>
    /// <remarks>
    /// When it is false with TLS on and no <see cref="CertificateValidation"/>,
    /// <see cref="AmqpClient"/> logs a warning when it starts.
    /// </remarks>
    public bool VerifyPeer { get; init; } = true;

    /// <summary>Client certificates for TLS authentication.</summary>
    public X509CertificateCollection? ClientCertificates { get; init; }

    /// <summary>Custom certificate validation. Overrides <see cref="VerifyPeer"/>.</summary>
    public RemoteCertificateValidationCallback? CertificateValidation { get; init; }

    /// <summary>Time limit for TCP connect, TLS and the AMQP handshake together.</summary>
    /// <remarks>Must be positive and at most about 49.7 days.</remarks>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>TCP keepalive settings. Null turns TCP keepalive off.</summary>
    /// <remarks>The default is 60 seconds idle, 10 seconds between probes and 3 probes.</remarks>
    public TcpKeepalive? Keepalive { get; init; } =
        new(TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(10), 3);

    /// <summary>Bytes of written but unsent frames before publishers wait.</summary>
    /// <remarks>
    /// Limits memory when the broker or the network is slower than the application. Must be
    /// positive.
    /// </remarks>
    public int MaxPendingWriteBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>Largest body in bytes of a message from the broker.</summary>
    /// <remarks>
    /// The default is 128 MiB, the default limit of LavinMQ. RabbitMQ 4 allows 16 MiB by default.
    /// The client checks the size that the header frame announces, before it allocates the body.
    /// It closes the connection with 501 FRAME_ERROR when the size is larger. Must be 1 to
    /// <see cref="Array.MaxLength"/>.
    /// </remarks>
    public int MaxMessageSize { get; init; } = 128 * 1024 * 1024;

    /// <summary>
    /// Logger for exceptions from the handlers of <see cref="AmqpConnection.Blocked"/>,
    /// <see cref="AmqpConnection.Unblocked"/>, <see cref="AmqpChannel.MessageReturned"/> and
    /// <see cref="AmqpChannel.Closed"/>.
    /// </summary>
    /// <remarks>
    /// With null, the exceptions are written to <see cref="System.Diagnostics.Trace"/>.
    /// <see cref="AmqpClient"/> uses <see cref="ClientOptions.Logger"/> when this is null. The
    /// logger is not part of <see cref="ToString"/>, and <see cref="Parse"/> does not set it.
    /// </remarks>
    public ILogger? Logger { get; init; }

    /// <summary>Parses an <c>amqp://</c> or <c>amqps://</c> URI.</summary>
    /// <remarks>
    /// Query parameters: <c>heartbeat</c> (seconds), <c>frame_max</c>, <c>channel_max</c>,
    /// <c>connection_name</c> (or <c>name</c>), <c>verify_peer</c>, <c>connect_timeout</c>
    /// (seconds), <c>keepalive</c> (<c>idle:interval:count</c>, times in seconds) and
    /// <c>max_message_size</c> (bytes). The URI does not have the other settings. Set them with a
    /// <c>with</c> expression on the result. The connect checks the ranges of the values. This
    /// method does not.
    /// </remarks>
    /// <param name="uri">
    /// The URI, for example <c>amqps://user:password@broker.example.com/vhost</c>.
    /// </param>
    /// <returns>
    /// The settings from the URI. Settings that the URI does not give have their defaults.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="uri"/> is null.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="uri"/> is not a valid URI, its scheme is not <c>amqp</c> or <c>amqps</c>,
    /// or a query parameter has a value that is not valid.
    /// </exception>
    /// <example>
    /// Parse a URI, then set client certificates, which the URI does not have:
    /// <code language="csharp">
    /// var options = ConnectionOptions.Parse("amqps://broker.example.com?heartbeat=30") with
    /// {
    ///     ClientCertificates = certs,
    /// };
    /// await using AmqpConnection conn = await AmqpConnection.ConnectAsync(options);
    /// </code>
    /// </example>
    public static ConnectionOptions Parse(string uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!Uri.TryCreate(uri, UriKind.Absolute, out Uri? parsed))
            throw new ArgumentException($"Invalid AMQP URI: {Redact(uri)}", nameof(uri));
        bool tls = parsed.Scheme switch
        {
            "amqp" => false,
            "amqps" => true,
            _ => throw new ArgumentException(
                $"Unsupported URI scheme '{parsed.Scheme}', use amqp or amqps",
                nameof(uri)
            ),
        };
        var options = new ConnectionOptions
        {
            Tls = tls,
            Host = string.IsNullOrEmpty(parsed.Host) ? "localhost" : parsed.IdnHost,
        };
        if (!parsed.IsDefaultPort && parsed.Port >= 0)
            options = options with { Port = parsed.Port };
        options = WithUserInfo(options, parsed.UserInfo);
        string path = parsed.AbsolutePath;
        if (path.Length > 1)
            options = options with { VirtualHost = Uri.UnescapeDataString(path[1..]) };
        return WithQuery(options, parsed.Query);
    }

    private static ConnectionOptions WithUserInfo(ConnectionOptions options, string userInfo)
    {
        if (string.IsNullOrEmpty(userInfo))
            return options;
        int colon = userInfo.IndexOf(':', StringComparison.Ordinal);
        string user = colon < 0 ? userInfo : userInfo[..colon];
        string password = colon < 0 ? options.Password : userInfo[(colon + 1)..];
        return options with
        {
            User = Uri.UnescapeDataString(user),
            Password = Uri.UnescapeDataString(password),
        };
    }

    private static ConnectionOptions WithQuery(ConnectionOptions options, string query)
    {
        if (string.IsNullOrEmpty(query) || query == "?")
            return options;
        foreach (
            string pair in query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries)
        )
        {
            int eq = pair.IndexOf('=', StringComparison.Ordinal);
            string key = Uri.UnescapeDataString(eq < 0 ? pair : pair[..eq]);
            string value = eq < 0 ? "" : Uri.UnescapeDataString(pair[(eq + 1)..]);
            options = key switch
            {
                "heartbeat" => options with
                {
                    Heartbeat = TimeSpan.FromSeconds(ParseInt(key, value)),
                },
                "frame_max" => options with { FrameMax = ParseInt(key, value) },
                "channel_max" => options with { ChannelMax = ParseInt(key, value) },
                "connection_name" or "name" => options with { ConnectionName = value },
                "verify_peer" => options with
                {
                    VerifyPeer = value is not ("false" or "none" or "0"),
                },
                "connect_timeout" => options with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(ParseSeconds(key, value)),
                },
                "keepalive" => options with { Keepalive = ParseKeepalive(value) },
                "max_message_size" => options with { MaxMessageSize = ParseInt(key, value) },
                _ => options,
            };
        }
        return options;
    }

    private static int ParseInt(string key, string value) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int result)
            ? result
            : throw new ArgumentException($"Invalid value '{value}' for URI parameter {key}");

    private static double ParseSeconds(string key, string value) =>
        double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double result)
        && result > 0
        && result <= TimeSpan.MaxValue.TotalSeconds
            ? result
            : throw new ArgumentException(
                $"Invalid value '{value}' for URI parameter {key}, expected positive seconds"
            );

    private static TcpKeepalive? ParseKeepalive(string value)
    {
        if (value is "" or "0" or "false")
            return null;
        string[] parts = value.Split(':');
        if (parts.Length != 3)
            throw new ArgumentException(
                $"Invalid keepalive '{value}', expected idle:interval:count"
            );
        return new TcpKeepalive(
            TimeSpan.FromSeconds(ParseInt("keepalive", parts[0])),
            TimeSpan.FromSeconds(ParseInt("keepalive", parts[1])),
            ParseInt("keepalive", parts[2])
        );
    }

    internal void Validate()
    {
        if (FrameMax < 4096)
            throw new ArgumentOutOfRangeException(nameof(FrameMax), FrameMax, "Minimum is 4096");
        if (ChannelMax is < 1 or > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(
                nameof(ChannelMax),
                ChannelMax,
                "Must be 1 to 65535"
            );
        if (
            Heartbeat is { } heartbeat
            && (
                heartbeat.Ticks % TimeSpan.TicksPerSecond != 0
                || heartbeat.TotalSeconds is < 0 or > ushort.MaxValue
            )
        )
            throw new ArgumentOutOfRangeException(
                nameof(Heartbeat),
                Heartbeat,
                "Must be whole seconds, 0 to 65535"
            );
        if (
            Keepalive is var (idle, interval, count)
            && (
                idle.Ticks % TimeSpan.TicksPerSecond != 0
                || idle.TotalSeconds is < 1 or > 32767
                || interval.Ticks % TimeSpan.TicksPerSecond != 0
                || interval.TotalSeconds is < 1 or > 32767
                || count is < 1 or > 127
            )
        )
            throw new ArgumentOutOfRangeException(
                nameof(Keepalive),
                Keepalive,
                "Idle and interval must be whole seconds, 1 to 32767, count 1 to 127"
            );
        if (ConnectTimeout <= TimeSpan.Zero || ConnectTimeout.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(
                nameof(ConnectTimeout),
                ConnectTimeout,
                "Must be positive and not longer than about 49.7 days"
            );
        if (MaxPendingWriteBytes < 1)
            throw new ArgumentOutOfRangeException(
                nameof(MaxPendingWriteBytes),
                MaxPendingWriteBytes,
                "Must be positive"
            );
        if (MaxMessageSize < 1 || MaxMessageSize > Array.MaxLength)
            throw new ArgumentOutOfRangeException(
                nameof(MaxMessageSize),
                MaxMessageSize,
                $"Must be 1 to {Array.MaxLength}"
            );
    }

    internal static string Redact(string uri)
    {
        int at = uri.LastIndexOf('@');
        int scheme = uri.IndexOf("://", StringComparison.Ordinal);
        return at > 0 && scheme > 0 && at > scheme
            ? string.Concat(uri.AsSpan(0, scheme + 3), "***", uri.AsSpan(at))
            : uri;
    }

    /// <summary>Returns the settings as a URI without the password.</summary>
    /// <returns>
    /// The URI with scheme, user, host, port and virtual host, for example
    /// <c>amqps://guest@localhost:5671/%2F</c>.
    /// </returns>
    public override string ToString() =>
        $"{(Tls ? "amqps" : "amqp")}://{User}@{UriHost}:{Port}/{Uri.EscapeDataString(VirtualHost)}";

    private string UriHost => Host.Contains(':', StringComparison.Ordinal) ? $"[{Host}]" : Host;
}

/// <summary>Settings for TCP keepalive on a connection.</summary>
/// <param name="Idle">
/// Time without data before the first probe. Whole seconds, 1 to 32767.
/// </param>
/// <param name="Interval">Time between probes. Whole seconds, 1 to 32767.</param>
/// <param name="Count">Probes without an answer before the connection fails. 1 to 127.</param>
public sealed record TcpKeepalive(TimeSpan Idle, TimeSpan Interval, int Count);
