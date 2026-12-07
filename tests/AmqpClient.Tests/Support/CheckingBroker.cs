using System.Buffers.Binary;
using System.Reflection;
using System.Text;
using CloudAMQP.Amqp.Protocol;
using static CloudAMQP.Amqp.Tests.Support.FakeBroker;

namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>
/// A <see cref="FakeBroker"/> that a test drives 1 action at a time and that checks every frame
/// the client sends against the AMQP 0-9-1 rules for the lifecycle of channels and of the
/// connection. A frame that breaks a rule is recorded in <see cref="Violations"/>. The broker
/// itself only sends what a correct broker may send in its state, so the client must never see a
/// protocol error.
/// </summary>
/// <remarks>
/// The rules, per channel ID: only channel.open on an ID that is not open. After the client's
/// channel.close, only close-ok to a close from the broker, until the broker's close-ok. After the
/// broker's channel.close, frames that crossed it are discarded, a crossing close is answered
/// with close-ok, and the ID is free once the broker has received close-ok to its close and sent
/// close-ok to the client's. For the connection: after the client's connection.close only
/// close-ok to a close from the broker, nothing after the client's connection.close-ok, and a
/// close from the broker is answered with close-ok before the socket closes.
/// <para>
/// A frame is checked against the state when it was read. The broker updates its state before
/// it writes, and every rule allows at least as much after a send of the broker as before, so a
/// frame that crossed a send is never reported.
/// </para>
/// </remarks>
internal sealed class CheckingBroker(Action<string> log, bool sendsAfterCloseAllowed)
    : IAsyncDisposable
{
    /// <summary>The ID of a request whose arguments carry none.</summary>
    public const int NoId = -1;

    private static readonly Dictionary<uint, string> Names = MethodNames();

    private readonly FakeBroker _broker = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly object _lock = new();
    private readonly Dictionary<ushort, ChannelState> _channels = [];

    // Per channel ID, outlives the channel: -1 while a header is due, else body bytes still due
    private readonly Dictionary<ushort, long> _content = [];
    private readonly List<string> _violations = [];
    private readonly HashSet<int> _received = [];
    private readonly HashSet<int> _replied = [];
    private readonly HashSet<int> _acked = [];
    private readonly HashSet<int> _nacked = [];
    private readonly List<int> _secrets = [];
    private TaskCompletionSource _readable = Signal(done: true);
    private TaskCompletionSource _frameRead = Signal(done: false);
    private Task _readLoop = Task.CompletedTask;
    private long _clientCloseAt;
    private bool _clientClose;
    private bool _clientCloseOk;
    private bool _brokerClose;
    private bool _brokerCloseOk;
    private bool _closeUnread;
    private bool _dropped;
    private bool _ended;

    /// <summary>A sync request waiting for its reply.</summary>
    public sealed record Request(ushort Channel, uint Method, int Id)
    {
        public override string ToString() =>
            $"{Name(Method)} ch {Channel}" + (Id == NoId ? "" : $" #{Id}");
    }

    private sealed class ChannelState
    {
        public bool Open;
        public bool ClientClose;
        public bool BrokerClose;
        public bool Confirm;
        public ulong PublishSeq;
        public readonly List<Request> Pending = [];
        public readonly List<(ulong Seq, int Id)> Unconfirmed = [];
    }

    public bool Reading => _readable.Task.IsCompleted;

    /// <summary>True once the client's socket is closed (or dropped by the broker).</summary>
    public bool Ended
    {
        get
        {
            lock (_lock)
                return _ended;
        }
    }

    /// <summary>True once the broker has read the client's connection.close.</summary>
    public bool ClientClosed
    {
        get
        {
            lock (_lock)
                return _clientClose;
        }
    }

    /// <summary>Completes when the next frame is read.</summary>
    public Task FrameRead
    {
        get
        {
            lock (_lock)
                return _frameRead.Task;
        }
    }

    /// <summary>Ends when the client's socket is closed.</summary>
    public Task ReadLoop => _readLoop;

    public IReadOnlyList<string> Violations
    {
        get
        {
            lock (_lock)
                return [.. _violations];
        }
    }

    /// <summary>The broker read the request with this ID.</summary>
    public bool Received(int id)
    {
        lock (_lock)
            return _received.Contains(id);
    }

    /// <summary>The broker sent the reply to the request with this ID.</summary>
    public bool Replied(int id)
    {
        lock (_lock)
            return _replied.Contains(id);
    }

    public bool Acked(int id)
    {
        lock (_lock)
            return _acked.Contains(id);
    }

    public bool Nacked(int id)
    {
        lock (_lock)
            return _nacked.Contains(id);
    }

    public async Task<AmqpConnection> ConnectAsync(CancellationToken ct)
    {
        AmqpConnection connection = await _broker.ConnectAsync(ct);
        _readLoop = Task.Run(ReadLoopAsync, CancellationToken.None);
        return connection;
    }

    /// <summary>Stops reading the socket, after the frame that is being read.</summary>
    public void StopReading()
    {
        lock (_lock)
        {
            if (_readable.Task.IsCompleted)
                _readable = Signal(done: false);
            _closeUnread |= _brokerClose;
        }
        log("broker stops reading");
    }

    public void ResumeReading()
    {
        lock (_lock)
            _readable.TrySetResult();
        log("broker reads again");
    }

    /// <summary>The requests the broker may reply to now, in the order it read them.</summary>
    public List<Request> PendingRequests()
    {
        lock (_lock)
        {
            var pending = new List<Request>();
            if (!_brokerClose && !_brokerCloseOk && !_dropped)
            {
                // update-secret-ok carries nothing to match it to a request, so only the oldest
                if (_secrets.Count > 0)
                    pending.Add(new Request(0, Method.ConnectionUpdateSecret, _secrets[0]));
                foreach (ushort id in _channels.Keys.Order())
                {
                    ChannelState ch = _channels[id];
                    if (ch.Open && !ch.BrokerClose && ch.Pending.Count > 0)
                        pending.Add(ch.Pending[0]);
                }
            }
            return pending;
        }
    }

    /// <summary>
    /// Replies to <paramref name="request"/>, which must be from <see cref="PendingRequests"/>.
    /// With <paramref name="marker"/>, connection.blocked follows in the same write, so the test
    /// can see when the client has handled the reply.
    /// </summary>
    public Task ReplyAsync(Request request, bool empty, bool marker)
    {
        byte[] frames;
        lock (_lock)
        {
            if (request.Channel == 0)
                _secrets.Remove(request.Id);
            else
                _channels[request.Channel].Pending.Remove(request);
            if (request.Id != NoId)
                _replied.Add(request.Id);
            frames = request.Method switch
            {
                Method.ConnectionUpdateSecret => MethodFrame(
                    0,
                    Method.ConnectionUpdateSecretOk,
                    []
                ),
                Method.ChannelOpen => MethodFrame(request.Channel, Method.ChannelOpenOk, U32(0)),
                Method.BasicQos => MethodFrame(request.Channel, Method.BasicQosOk, []),
                Method.ConfirmSelect => MethodFrame(request.Channel, Method.ConfirmSelectOk, []),
                Method.QueueDeclare => MethodFrame(
                    request.Channel,
                    Method.QueueDeclareOk,
                    [.. ShortString($"q{request.Id}"), .. U32(0), .. U32(0)]
                ),
                Method.BasicGet when empty => MethodFrame(
                    request.Channel,
                    Method.BasicGetEmpty,
                    [0]
                ),
                Method.BasicGet => GetOk(request),
                _ => throw new InvalidOperationException($"No reply for {request}"),
            };
            if (marker)
                frames = [.. frames, .. MethodFrame(0, Method.ConnectionBlocked, ShortString("m"))];
        }
        log($"broker > reply to {request}" + (marker ? " + blocked" : ""));
        return SendAsync(frames);
    }

    public Task UnblockAsync()
    {
        log("broker > unblocked");
        return SendAsync(MethodFrame(0, Method.ConnectionUnblocked, []));
    }

    /// <summary>Channels with publishes that the broker can confirm, by ID.</summary>
    public List<ushort> ChannelsToConfirm()
    {
        lock (_lock)
            return
            [
                .. _channels
                    .Where(c => CanSend(c.Value) && c.Value.Unconfirmed.Count > 0)
                    .Select(c => c.Key)
                    .Order(),
            ];
    }

    /// <summary>
    /// Acks or nacks the oldest publish on the channel, or with <paramref name="upTo"/> &gt; 1
    /// acks that many with multiple.
    /// </summary>
    public Task ConfirmAsync(ushort channel, int upTo, bool nack)
    {
        byte[] frame;
        lock (_lock)
        {
            List<(ulong Seq, int Id)> unconfirmed = _channels[channel].Unconfirmed;
            int count = nack ? 1 : Math.Min(upTo, unconfirmed.Count);
            (ulong seq, _) = unconfirmed[count - 1];
            foreach ((_, int id) in unconfirmed.Take(count))
                (nack ? _nacked : _acked).Add(id);
            unconfirmed.RemoveRange(0, count);
            byte bits = (byte)(count > 1 ? 1 : 0);
            frame = MethodFrame(
                channel,
                nack ? Method.BasicNack : Method.BasicAck,
                [.. U64(seq), bits]
            );
            log($"broker > {(nack ? "nack" : "ack")} ch {channel} up to seq {seq}");
        }
        return SendAsync(frame);
    }

    /// <summary>Channels the broker may close, by ID.</summary>
    public List<ushort> ChannelsToClose()
    {
        lock (_lock)
            return [.. _channels.Where(c => CanSend(c.Value)).Select(c => c.Key).Order()];
    }

    /// <summary>Sends channel.close with 406 PRECONDITION_FAILED.</summary>
    public Task CloseChannelAsync(ushort channel)
    {
        lock (_lock)
        {
            ChannelState ch = _channels[channel];
            ch.BrokerClose = true;
            ch.Pending.Clear();
            ch.Unconfirmed.Clear();
        }
        log($"broker > channel.close ch {channel}");
        return SendAsync(
            MethodFrame(
                channel,
                Method.ChannelClose,
                [.. U16(406), .. ShortString("PRECONDITION_FAILED"), .. U16(0), .. U16(0)]
            )
        );
    }

    /// <summary>Channels the client closed that wait for the broker's close-ok, by ID.</summary>
    public List<ushort> ChannelsClosedByTheClient()
    {
        lock (_lock)
        {
            if (_brokerClose || _brokerCloseOk || _dropped)
                return [];
            return [.. _channels.Where(c => c.Value.ClientClose).Select(c => c.Key).Order()];
        }
    }

    public Task CloseOkAsync(ushort channel)
    {
        lock (_lock)
        {
            ChannelState ch = _channels[channel];
            ch.ClientClose = false;
            ch.Pending.Clear();
            ch.Unconfirmed.Clear();
            if (!ch.BrokerClose)
                _channels.Remove(channel);
        }
        log($"broker > channel.close-ok ch {channel}");
        return SendAsync(MethodFrame(channel, Method.ChannelCloseOk, []));
    }

    /// <summary>Sends connection.close, unless the broker closed or dropped it.</summary>
    public Task CloseConnectionAsync()
    {
        lock (_lock)
        {
            if (_brokerClose || _brokerCloseOk || _dropped)
                return Task.CompletedTask;
            _brokerClose = true;
            _closeUnread |= !_readable.Task.IsCompleted;
        }
        log("broker > connection.close");
        return SendAsync(
            MethodFrame(
                0,
                Method.ConnectionClose,
                [.. U16(320), .. ShortString("FORCED"), 0, 0, 0, 0]
            )
        );
    }

    /// <summary>Answers the client's connection.close, if the broker has read it.</summary>
    public Task CloseOkConnectionAsync()
    {
        lock (_lock)
        {
            if (!_clientClose || _brokerCloseOk || _dropped)
                return Task.CompletedTask;
            _brokerCloseOk = true;
        }
        log("broker > connection.close-ok");
        return SendAsync(MethodFrame(0, Method.ConnectionCloseOk, []));
    }

    public void Drop()
    {
        lock (_lock)
        {
            _dropped = true;
            _readable.TrySetResult();
        }
        log("broker drops the connection");
        _broker.Drop();
    }

    private async Task SendAsync(byte[] frames)
    {
        try
        {
            await _broker.SendFramesAsync(frames, _stop.Token);
        }
        // The socket is closed; InvalidOperationException when the TcpClient knows it already
        catch (Exception e)
            when (e is IOException or ObjectDisposedException or InvalidOperationException)
        {
            log($"broker send failed: {e.GetType().Name}");
        }
    }

    private bool CanSend(ChannelState ch) =>
        !_brokerClose && !_brokerCloseOk && !_dropped && ch.Open && !ch.BrokerClose;

    private async Task ReadLoopAsync()
    {
        try
        {
            while (true)
            {
                Task readable;
                lock (_lock)
                    readable = _readable.Task;
                await readable.WaitAsync(_stop.Token);
                FakeBroker.Frame frame = await _broker.ReadAsync(_stop.Token);
                TaskCompletionSource read;
                lock (_lock)
                {
                    Check(frame);
                    read = _frameRead;
                    _frameRead = Signal(done: false);
                }
                read.TrySetResult();
            }
        }
        catch (Exception e)
            when (e
                    is EndOfStreamException
                        or IOException
                        or ObjectDisposedException
                        or InvalidOperationException
                        or OperationCanceledException
            )
        {
            TaskCompletionSource read;
            lock (_lock)
            {
                _ended = true;
                bool crossedLongAgo =
                    _clientClose && Environment.TickCount64 - _clientCloseAt > 4000;
                if (
                    _brokerClose
                    && !_clientCloseOk
                    && !_dropped
                    && !_closeUnread
                    && !crossedLongAgo
                    && !_stop.IsCancellationRequested
                )
                    Violation($"socket closed ({e.GetType().Name}) without connection.close-ok");
                read = _frameRead;
            }
            log($"broker read loop ends: {e.GetType().Name}");
            read.TrySetResult();
        }
    }

    private void Check(FakeBroker.Frame frame)
    {
        if (_clientCloseOk)
        {
            Violation($"{Describe(frame)} after connection.close-ok");
            return;
        }
        if (frame.Type == FrameType.Heartbeat)
            return;
        if (frame.Channel == 0)
            CheckConnectionFrame(frame);
        else if (_clientClose)
            AfterClientClose(frame);
        else
            CheckChannelFrame(frame);
    }

    private void CheckConnectionFrame(FakeBroker.Frame frame)
    {
        log($"broker < {Describe(frame)}");
        uint method = frame.Method;
        if (_clientClose && !(method == Method.ConnectionCloseOk && _brokerClose))
        {
            AfterClientClose(frame);
            return;
        }
        switch (method)
        {
            case Method.ConnectionClose:
                _clientClose = true;
                _clientCloseAt = Environment.TickCount64;
                break;
            case Method.ConnectionCloseOk when _brokerClose:
                _clientCloseOk = true;
                break;
            case Method.ConnectionUpdateSecret:
                int length = BinaryPrimitives.ReadInt32BigEndian(frame.Payload.AsSpan(4));
                int id = CallId(Encoding.UTF8.GetString(frame.Payload, 8, length));
                _received.Add(id);
                if (!_brokerClose)
                    _secrets.Add(id);
                break;
            default:
                Violation($"unexpected {Describe(frame)}");
                break;
        }
    }

    private void CheckChannelFrame(FakeBroker.Frame frame)
    {
        ushort id = frame.Channel;
        long due = _content.GetValueOrDefault(id);
        if (frame.Type == FrameType.Header)
        {
            if (due != -1)
                Violation($"content header on channel {id} without basic.publish");
            _content[id] = BinaryPrimitives.ReadInt64BigEndian(frame.Payload.AsSpan(4));
            return;
        }
        if (frame.Type == FrameType.Body)
        {
            if (due < frame.Payload.Length)
                Violation($"content body on channel {id} without a header for it");
            _content[id] = due - frame.Payload.Length;
            return;
        }
        if (due != 0)
            Violation($"{Describe(frame)} in the middle of a message");
        uint method = frame.Method;
        _content[id] = method == Method.BasicPublish ? -1 : 0;
        if (!_channels.TryGetValue(id, out ChannelState? ch))
            _channels[id] = ch = new ChannelState();
        if (method != Method.BasicPublish || CallId(PublishKey(frame)) != NoId)
            log($"broker < {Describe(frame)}");
        if (!ch.Open)
        {
            if (method == Method.ChannelOpen)
            {
                ch.Open = true;
                ch.Pending.Add(new Request(id, method, NoId));
            }
            else
            {
                Violation($"{Describe(frame)} on a channel that is not open");
            }
            return;
        }
        if (method == Method.ChannelOpen)
        {
            string state =
                ch.ClientClose ? "waits for the broker's close-ok"
                : ch.BrokerClose ? "waits for the client's close-ok"
                : "is open";
            Violation($"{Describe(frame)} on a channel that {state}");
            return;
        }
        if (ch.ClientClose)
        {
            if (method == Method.ChannelCloseOk && ch.BrokerClose)
                ch.BrokerClose = false;
            else
                Violation($"{Describe(frame)} after the client's channel.close");
            return;
        }
        if (ch.BrokerClose)
        {
            if (method == Method.ChannelCloseOk)
                _channels.Remove(id);
            else if (method == Method.ChannelClose)
                ch.ClientClose = true;
            // Anything else crossed the broker's close and is discarded
            return;
        }
        switch (method)
        {
            case Method.ChannelClose:
                ch.ClientClose = true;
                break;
            case Method.ConfirmSelect:
                ch.Confirm = true;
                ch.Pending.Add(new Request(id, method, NoId));
                break;
            case Method.BasicPublish:
                if (ch.Confirm)
                    ch.Unconfirmed.Add((++ch.PublishSeq, CallId(PublishKey(frame))));
                break;
            case Method.BasicQos:
                AddRequest(ch, new Request(id, method, ReadUInt16(frame, 8)));
                break;
            case Method.QueueDeclare or Method.BasicGet:
                AddRequest(ch, new Request(id, method, CallId(ReadShortString(frame, 6))));
                break;
            default:
                Violation($"unexpected {Describe(frame)}");
                break;
        }
    }

    private void AddRequest(ChannelState ch, Request request)
    {
        _received.Add(request.Id);
        if (!_brokerClose)
            ch.Pending.Add(request);
    }

    private void AfterClientClose(FakeBroker.Frame frame)
    {
        if (sendsAfterCloseAllowed)
            log($"broker discards {Describe(frame)} after connection.close");
        else
            Violation($"{Describe(frame)} after connection.close");
    }

    private void Violation(string message)
    {
        _violations.Add(message);
        log($"VIOLATION: {message}");
    }

    private static string Describe(FakeBroker.Frame frame) =>
        frame.Type == FrameType.Method
            ? $"{Name(frame.Method)} ch {frame.Channel}" + RequestId(frame)
            : $"frame type {frame.Type} ch {frame.Channel}";

    private static string RequestId(FakeBroker.Frame frame) =>
        frame.Method switch
        {
            Method.BasicQos => $" #{ReadUInt16(frame, 8)}",
            Method.QueueDeclare or Method.BasicGet => $" {ReadShortString(frame, 6)}",
            Method.BasicPublish => $" {PublishKey(frame)}",
            _ => "",
        };

    private static string Name(uint method) =>
        Names.TryGetValue(method, out string? name) ? name : Method.Name(method);

    private static Dictionary<uint, string> MethodNames()
    {
        var names = new Dictionary<uint, string>();
        foreach (
            FieldInfo field in typeof(Method).GetFields(BindingFlags.Public | BindingFlags.Static)
        )
        {
            if (field.IsLiteral)
                names.TryAdd((uint)field.GetRawConstantValue()!, field.Name);
        }
        return names;
    }

    private static byte[] GetOk(Request request)
    {
        byte[] getOk = MethodFrame(
            request.Channel,
            Method.BasicGetOk,
            [.. U64(1), 0, 0, .. ShortString($"g{request.Id}"), .. U32(0)]
        );
        byte[] header = [0, 60, 0, 0, .. U64(1), 0, 0];
        return
        [
            .. getOk,
            .. ContentFrame(FrameType.Header, request.Channel, header),
            .. ContentFrame(FrameType.Body, request.Channel, "m"u8.ToArray()),
        ];
    }

    private static byte[] ContentFrame(byte type, ushort channel, byte[] payload) =>
        [type, .. U16(channel), .. U32((uint)payload.Length), .. payload, FrameType.End];

    private static string PublishKey(FakeBroker.Frame frame)
    {
        int exchange = frame.Payload[6];
        return ReadShortString(frame, 7 + exchange);
    }

    private static int ReadUInt16(FakeBroker.Frame frame, int offset) =>
        BinaryPrimitives.ReadUInt16BigEndian(frame.Payload.AsSpan(offset));

    private static string ReadShortString(FakeBroker.Frame frame, int offset) =>
        Encoding.UTF8.GetString(frame.Payload, offset + 1, frame.Payload[offset]);

    private static int CallId(string text) =>
        text.Length > 1 && int.TryParse(text.AsSpan(1), out int id) ? id : NoId;

    private static byte[] ShortString(string text) =>
        [(byte)Encoding.UTF8.GetByteCount(text), .. Encoding.UTF8.GetBytes(text)];

    private static byte[] U64(ulong value) => [.. U32((uint)(value >> 32)), .. U32((uint)value)];

    private static TaskCompletionSource Signal(bool done)
    {
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (done)
            signal.SetResult();
        return signal;
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await _broker.DisposeAsync();
        await _readLoop.WaitAsync(TimeSpan.FromSeconds(10));
        _stop.Dispose();
    }
}
