using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>
/// A TCP proxy in front of the broker, to simulate network failures: <see cref="Cut"/> drops every
/// connection, <see cref="Down"/> refuses new ones, and <see cref="Freeze"/> stops forwarding while
/// keeping sockets open (only heartbeats notice). <see cref="FreezeReplies"/> stops only the
/// broker's bytes, <see cref="FreezeRequests"/> only the client's. With <c>tls</c> it serves TLS
/// to the client with a self-signed certificate for another host name.
/// </summary>
public sealed class TcpProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly ConnectionOptions _broker = ConnectionOptions.Parse(Broker.Uri);
    private readonly ConcurrentDictionary<Pair, byte> _pairs = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _acceptLoop;
    private readonly X509Certificate2? _certificate;
    private volatile TaskCompletionSource _thawed = Thawed();
    private volatile TaskCompletionSource _repliesThawed = Thawed();
    private volatile TaskCompletionSource _requestsThawed = Thawed();
    private int _accepted;
    private long _forwarded;

    private sealed record Pair(TcpClient Client, TcpClient Server);

    public TcpProxy(bool tls = false)
    {
        if (_broker.Tls)
            throw new NotSupportedException(
                "TcpProxy forwards plain TCP, set AMQP_URL to an amqp:// URI"
            );
        if (tls)
        {
            using var rsa = RSA.Create(2048);
            using X509Certificate2 certificate = new CertificateRequest(
                "CN=not-the-broker",
                rsa,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1
            ).CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
            _certificate = X509CertificateLoader.LoadPkcs12(
                certificate.Export(X509ContentType.Pfx, "x"),
                "x"
            );
        }
        _listener.Start();
        _acceptLoop = AcceptLoopAsync();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    /// <summary>
    /// AMQP URI through the proxy, with the user, password and vhost of the broker URI.
    /// </summary>
    public string Uri(string query = "") =>
        $"{(_certificate is null ? "amqp" : "amqps")}://{System.Uri.EscapeDataString(_broker.User)}"
        + $":{System.Uri.EscapeDataString(_broker.Password)}@127.0.0.1:{Port}"
        + $"/{System.Uri.EscapeDataString(_broker.VirtualHost)}{query}";

    /// <summary>Connections accepted so far.</summary>
    public int Accepted => Volatile.Read(ref _accepted);

    /// <summary>Bytes of the client forwarded to the broker so far.</summary>
    public long Forwarded => Interlocked.Read(ref _forwarded);

    /// <summary>When true, new connections are accepted and closed right away.</summary>
    public bool Down { get; set; }

    /// <summary>Closes every proxied connection. New connections still work.</summary>
    public void Cut()
    {
        foreach (Pair pair in _pairs.Keys)
            Close(pair);
    }

    /// <summary>Stops forwarding bytes but keeps the sockets open.</summary>
    public void Freeze()
    {
        if (_thawed.Task.IsCompleted)
            _thawed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>
    /// Stops forwarding the broker's bytes. The client's bytes still reach the broker.
    /// </summary>
    public void FreezeReplies()
    {
        if (_repliesThawed.Task.IsCompleted)
            _repliesThawed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
    }

    /// <summary>
    /// Stops forwarding the client's bytes. The broker's bytes still reach the client.
    /// </summary>
    public void FreezeRequests()
    {
        if (_requestsThawed.Task.IsCompleted)
            _requestsThawed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
    }

    /// <summary>Forwards the broker's bytes again after <see cref="FreezeReplies"/>.</summary>
    public void UnfreezeReplies() => _repliesThawed.TrySetResult();

    /// <summary>Forwards bytes again.</summary>
    public void Unfreeze()
    {
        _thawed.TrySetResult();
        _repliesThawed.TrySetResult();
        _requestsThawed.TrySetResult();
    }

    private static TaskCompletionSource Thawed()
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        tcs.SetResult();
        return tcs;
    }

    private async Task AcceptLoopAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(_stop.Token);
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
                return;
            }
            Interlocked.Increment(ref _accepted);
            if (Down)
            {
                client.Dispose();
                continue;
            }
            _ = ServeAsync(client);
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        var server = new TcpClient();
        Stream fromClient;
        Stream toBroker;
        try
        {
            fromClient = client.GetStream();
            if (_certificate is not null)
            {
                var tls = new SslStream(fromClient);
                fromClient = tls;
                await tls.AuthenticateAsServerAsync(
                    new SslServerAuthenticationOptions { ServerCertificate = _certificate },
                    _stop.Token
                );
            }
            await server.ConnectAsync(_broker.Host, _broker.Port, _stop.Token);
            toBroker = server.GetStream();
        }
        catch (Exception)
        {
            client.Dispose();
            server.Dispose();
            return;
        }
        var pair = new Pair(client, server);
        _pairs[pair] = 0;
        await Task.WhenAny(
            PumpAsync(fromClient, toBroker, replies: false),
            PumpAsync(toBroker, fromClient, replies: true)
        );
        Close(pair);
    }

    private async Task PumpAsync(Stream input, Stream output, bool replies)
    {
        byte[] buffer = new byte[65536];
        try
        {
            while (true)
            {
                int read = await input.ReadAsync(buffer, _stop.Token);
                if (read == 0)
                    return;
                await _thawed.Task.WaitAsync(_stop.Token);
                await (replies ? _repliesThawed : _requestsThawed).Task.WaitAsync(_stop.Token);
                await output.WriteAsync(buffer.AsMemory(0, read), _stop.Token);
                if (!replies)
                    Interlocked.Add(ref _forwarded, read);
            }
        }
        catch (Exception)
        {
            // Either side closed; ServeAsync closes the pair.
        }
    }

    private void Close(Pair pair)
    {
        if (!_pairs.TryRemove(pair, out _))
            return;
        pair.Client.Client.LingerState = new LingerOption(true, 0); // RST, like a dropped network
        pair.Client.Dispose();
        pair.Server.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        Cut();
        Unfreeze();
        await _acceptLoop;
        _stop.Dispose();
        _certificate?.Dispose();
    }
}
