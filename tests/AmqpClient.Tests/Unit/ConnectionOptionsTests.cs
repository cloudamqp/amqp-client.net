using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class ConnectionOptionsTests
{
    [Fact]
    public void Plain_uri_gets_defaults()
    {
        var o = ConnectionOptions.Parse("amqp://broker.example.com");
        Assert.Equal("broker.example.com", o.Host);
        Assert.Equal(5672, o.Port);
        Assert.False(o.Tls);
        Assert.Equal("guest", o.User);
        Assert.Equal("guest", o.Password);
        Assert.Equal("/", o.VirtualHost);
        Assert.Null(o.Heartbeat);
        Assert.Equal(131_072, o.FrameMax);
        Assert.Equal(2048, o.ChannelMax);
        Assert.Null(o.ConnectionName);
        Assert.True(o.VerifyPeer);
        Assert.Equal(TimeSpan.FromSeconds(30), o.ConnectTimeout);
        Assert.Equal(
            new TcpKeepalive(TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(10), 3),
            o.Keepalive
        );
        Assert.Equal(128 * 1024 * 1024, o.MaxMessageSize);
    }

    [Fact]
    public void Amqps_uses_tls_and_port_5671()
    {
        var o = ConnectionOptions.Parse("amqps://host");
        Assert.True(o.Tls);
        Assert.Equal(5671, o.Port);
    }

    [Fact]
    public void Port_follows_tls_when_it_is_not_set()
    {
        var tls = new ConnectionOptions { Tls = true };
        Assert.Equal(5672, new ConnectionOptions().Port);
        Assert.Equal(5671, tls.Port);
        Assert.Equal(5671, (new ConnectionOptions() with { Tls = true }).Port);
        Assert.Equal(5671, (ConnectionOptions.Parse("amqp://host") with { Tls = true }).Port);
        Assert.Equal(5672, (ConnectionOptions.Parse("amqps://host") with { Tls = false }).Port);
        Assert.Equal("amqps://guest@localhost:5671/%2F", tls.ToString());
        Assert.Equal(tls, ConnectionOptions.Parse("amqps://localhost"));
        Assert.Equal(tls, ConnectionOptions.Parse("amqp://localhost") with { Tls = true });
    }

    [Fact]
    public void Port_that_is_set_stays_when_tls_changes()
    {
        Assert.Equal(5672, new ConnectionOptions { Port = 5672, Tls = true }.Port);
        Assert.Equal(1234, (new ConnectionOptions { Port = 1234 } with { Tls = true }).Port);
        Assert.Equal(5672, (ConnectionOptions.Parse("amqp://host:5672") with { Tls = true }).Port);
        Assert.Equal(
            5671,
            (ConnectionOptions.Parse("amqps://host:5671") with { Tls = false }).Port
        );
        ConnectionOptions roundTrip = ConnectionOptions.Parse(
            new ConnectionOptions { Tls = true }.ToString()
        );
        Assert.Equal((true, 5671), (roundTrip.Tls, roundTrip.Port));
    }

    [Theory]
    [InlineData("amqp://host:1234", 1234)]
    [InlineData("amqps://host:5672", 5672)]
    [InlineData("amqp://host:5671", 5671)]
    public void Explicit_port_wins(string uri, int port)
    {
        Assert.Equal(port, ConnectionOptions.Parse(uri).Port);
    }

    [Fact]
    public void User_and_password_are_percent_decoded()
    {
        var o = ConnectionOptions.Parse("amqp://us%40er:p%40ss%3Aw%2Fd%20x@host");
        Assert.Equal("us@er", o.User);
        Assert.Equal("p@ss:w/d x", o.Password);
    }

    [Fact]
    public void User_without_password_keeps_default_password()
    {
        var o = ConnectionOptions.Parse("amqp://alice@host");
        Assert.Equal("alice", o.User);
        Assert.Equal("guest", o.Password);
    }

    [Theory]
    [InlineData("amqp://host", "/")]
    [InlineData("amqp://host/", "/")]
    [InlineData("amqp://host/%2f", "/")]
    [InlineData("amqp://host/%2F", "/")]
    [InlineData("amqp://host/myvhost", "myvhost")]
    [InlineData("amqp://host/my%20vhost", "my vhost")]
    [InlineData("amqp://host/a%2Fb", "a/b")]
    public void Vhost_comes_from_the_decoded_path(string uri, string vhost)
    {
        Assert.Equal(vhost, ConnectionOptions.Parse(uri).VirtualHost);
    }

    [Fact]
    public void All_query_parameters_are_read()
    {
        var o = ConnectionOptions.Parse(
            "amqps://h/v?heartbeat=15&frame_max=8192&channel_max=100&connection_name=my%20app"
                + "&verify_peer=false&connect_timeout=2.5&keepalive=30:5:4&max_message_size=4096"
                + "&unknown=1"
        );
        Assert.Equal(TimeSpan.FromSeconds(15), o.Heartbeat);
        Assert.Equal(8192, o.FrameMax);
        Assert.Equal(100, o.ChannelMax);
        Assert.Equal("my app", o.ConnectionName);
        Assert.False(o.VerifyPeer);
        Assert.Equal(TimeSpan.FromSeconds(2.5), o.ConnectTimeout);
        Assert.Equal(
            new TcpKeepalive(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5), 4),
            o.Keepalive
        );
        Assert.Equal(4096, o.MaxMessageSize);
    }

    [Fact]
    public void Name_is_an_alias_for_connection_name()
    {
        Assert.Equal("svc", ConnectionOptions.Parse("amqp://h?name=svc").ConnectionName);
    }

    [Theory]
    [InlineData("false", false)]
    [InlineData("none", false)]
    [InlineData("0", false)]
    [InlineData("true", true)]
    [InlineData("peer", true)]
    public void Verify_peer_is_off_only_for_false_none_or_zero(string value, bool expected)
    {
        Assert.Equal(
            expected,
            ConnectionOptions.Parse($"amqps://h?verify_peer={value}").VerifyPeer
        );
    }

    [Theory]
    [InlineData("0")]
    [InlineData("false")]
    [InlineData("")]
    public void Keepalive_zero_turns_it_off(string value)
    {
        Assert.Null(ConnectionOptions.Parse($"amqp://h?keepalive={value}").Keepalive);
    }

    [Theory]
    [InlineData("keepalive=60:10")]
    [InlineData("keepalive=a:b:c")]
    [InlineData("heartbeat=abc")]
    [InlineData("heartbeat=")]
    [InlineData("frame_max=1.5")]
    [InlineData("channel_max=99999999999")]
    [InlineData("connect_timeout=1e300")]
    [InlineData("max_message_size=1MB")]
    public void Invalid_numbers_throw_argument_exception(string query)
    {
        Assert.Throws<ArgumentException>(() => ConnectionOptions.Parse($"amqp://h?{query}"));
    }

    [Theory]
    [InlineData("http://host")]
    [InlineData("amqpx://host")]
    public void Unsupported_scheme_throws(string uri)
    {
        var error = Assert.Throws<ArgumentException>(() => ConnectionOptions.Parse(uri));
        Assert.Contains("scheme", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Relative_uri_throws_without_leaking_the_password()
    {
        var error = Assert.Throws<ArgumentException>(() =>
            ConnectionOptions.Parse("user:secret@host")
        );
        Assert.DoesNotContain("secret", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Null_uri_throws()
    {
        Assert.Throws<ArgumentNullException>(() => ConnectionOptions.Parse(null!));
    }

    [Fact]
    public void ToString_hides_the_password()
    {
        var o = ConnectionOptions.Parse("amqps://bob:hunter2@host/vh");
        string text = o.ToString();
        Assert.Equal("amqps://bob@host:5671/vh", text);
        Assert.DoesNotContain("hunter2", text, StringComparison.Ordinal);
        Assert.Equal("amqp://guest@localhost:5672/%2F", new ConnectionOptions().ToString());
    }

    [Fact]
    public void A_logger_is_not_in_ToString_and_does_not_come_from_Parse()
    {
        ConnectionOptions parsed = ConnectionOptions.Parse("amqp://broker.example.com");
        ConnectionOptions o = parsed with { Logger = NullLogger.Instance };

        Assert.Null(parsed.Logger);
        Assert.Equal(parsed.ToString(), o.ToString());
        Assert.Equal(parsed with { Logger = NullLogger.Instance }, o);
        Assert.NotEqual(parsed, o);
    }

    [Fact]
    public void Credentials_ToString_hides_the_password()
    {
        var credentials = new Credentials("bob", "hunter2", DateTimeOffset.UnixEpoch);
        string text = credentials.ToString();
        Assert.StartsWith("Credentials { User = bob, ExpiresAt = ", text, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("amqp://user:secret@host/vh", "amqp://***@host/vh")]
    [InlineData("amqps://secret@host", "amqps://***@host")]
    [InlineData("amqp://host/vh", "amqp://host/vh")]
    [InlineData("not a uri", "not a uri")]
    public void Redact_replaces_user_info(string uri, string expected)
    {
        Assert.Equal(expected, ConnectionOptions.Redact(uri));
    }

    [Fact]
    public void Validate_accepts_defaults()
    {
        new ConnectionOptions().Validate();
        (
            new ConnectionOptions() with
            {
                FrameMax = 4096,
                ChannelMax = 1,
                Heartbeat = TimeSpan.Zero,
            }
        ).Validate();
        (
            new ConnectionOptions() with
            {
                ChannelMax = 65535,
                Heartbeat = TimeSpan.FromSeconds(65535),
            }
        ).Validate();
        (
            new ConnectionOptions() with
            {
                Keepalive = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), 1),
                ConnectTimeout = TimeSpan.FromTicks(1),
                MaxPendingWriteBytes = 1,
                MaxMessageSize = 1,
            }
        ).Validate();
        (
            new ConnectionOptions() with
            {
                Keepalive = new(TimeSpan.FromSeconds(32767), TimeSpan.FromSeconds(32767), 127),
                ConnectTimeout = TimeSpan.FromMilliseconds(4294967294d),
                MaxPendingWriteBytes = int.MaxValue,
                MaxMessageSize = Array.MaxLength,
            }
        ).Validate();
        (new ConnectionOptions() with { Keepalive = null }).Validate();
    }

    [Theory]
    [InlineData(4095, 2048, 60, nameof(ConnectionOptions.FrameMax))]
    [InlineData(131072, 0, 60, nameof(ConnectionOptions.ChannelMax))]
    [InlineData(131072, 65536, 60, nameof(ConnectionOptions.ChannelMax))]
    [InlineData(131072, 2048, -1, nameof(ConnectionOptions.Heartbeat))]
    [InlineData(131072, 2048, 65536, nameof(ConnectionOptions.Heartbeat))]
    [InlineData(131072, 2048, 1.5, nameof(ConnectionOptions.Heartbeat))]
    [InlineData(131072, 2048, 0.001, nameof(ConnectionOptions.Heartbeat))]
    public void Validate_rejects_out_of_range_values(
        int frameMax,
        int channelMax,
        double heartbeat,
        string param
    )
    {
        var o = new ConnectionOptions
        {
            FrameMax = frameMax,
            ChannelMax = channelMax,
            Heartbeat = TimeSpan.FromSeconds(heartbeat),
        };
        var error = Assert.Throws<ArgumentOutOfRangeException>(o.Validate);
        Assert.Equal(param, error.ParamName);
    }

    [Theory]
    [InlineData(0, 10, 3)]
    [InlineData(-1, 10, 3)]
    [InlineData(60, 0, 3)]
    [InlineData(60, 10, 0)]
    [InlineData(32768, 10, 3)]
    [InlineData(60, 32768, 3)]
    [InlineData(60, 10, 128)]
    [InlineData(60.5, 10, 3)]
    [InlineData(60, 1.5, 3)]
    public void Validate_rejects_a_keepalive_out_of_range(double idle, double interval, int count)
    {
        var o = new ConnectionOptions
        {
            Keepalive = new(TimeSpan.FromSeconds(idle), TimeSpan.FromSeconds(interval), count),
        };
        var error = Assert.Throws<ArgumentOutOfRangeException>(o.Validate);
        Assert.Equal(nameof(ConnectionOptions.Keepalive), error.ParamName);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(-5000)]
    [InlineData(4294967295d)]
    public void Validate_rejects_a_connect_timeout_that_the_timer_cannot_use(double milliseconds)
    {
        var o = new ConnectionOptions { ConnectTimeout = TimeSpan.FromMilliseconds(milliseconds) };
        var error = Assert.Throws<ArgumentOutOfRangeException>(o.Validate);
        Assert.Equal(nameof(ConnectionOptions.ConnectTimeout), error.ParamName);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(-2)]
    public void Validate_rejects_a_max_pending_write_bytes_below_1(int bytes)
    {
        var o = new ConnectionOptions { MaxPendingWriteBytes = bytes };
        var error = Assert.Throws<ArgumentOutOfRangeException>(o.Validate);
        Assert.Equal(nameof(ConnectionOptions.MaxPendingWriteBytes), error.ParamName);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MaxValue)]
    public void Validate_rejects_a_max_message_size_out_of_range(int bytes)
    {
        var o = new ConnectionOptions { MaxMessageSize = bytes };
        var error = Assert.Throws<ArgumentOutOfRangeException>(o.Validate);
        Assert.Equal(nameof(ConnectionOptions.MaxMessageSize), error.ParamName);
    }

    [Fact]
    public async Task Both_layers_validate_the_options_before_they_connect()
    {
        var o = ConnectionOptions.Parse("amqp://localhost:1?keepalive=0:10:3");

        Assert.Throws<ArgumentOutOfRangeException>(() => new AmqpClient(o));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            AmqpConnection.ConnectAsync(o, TestContext.Current.CancellationToken)
        );
    }

    [Fact]
    public void IPv6_literal_host_is_parsed_without_brackets()
    {
        var o = ConnectionOptions.Parse("amqp://guest:guest@[::1]:5673/");
        Assert.Equal("::1", o.Host);
        Assert.Equal(5673, o.Port);
    }

    [Fact]
    public void ToString_brackets_an_IPv6_host() =>
        Assert.Equal(
            "amqp://guest@[::1]:5672/%2F",
            ConnectionOptions.Parse("amqp://[::1]").ToString()
        );
}
