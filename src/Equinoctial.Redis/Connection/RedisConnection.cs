using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Represents a single connection to a Redis server.
/// </summary>
public sealed class RedisConnection : IAsyncDisposable, IDisposable
{
    private readonly ConnectionSettings _settings;
    private Socket? _socket;
    private Stream? _stream;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private readonly RespWriter _writer;
    private readonly RespReader _reader;
    private volatile bool _disposed;
    private volatile bool _connected;
    private DateTime _lastActivity;
    private RespProtocol _negotiatedProtocol = RespProtocol.Resp2;

    /// <summary>Gets whether the connection is currently connected.</summary>
    public bool IsConnected => _connected && !_disposed && _socket?.Connected == true;

    /// <summary>Gets the time of last activity on this connection.</summary>
    public DateTime LastActivity => _lastActivity;

    /// <summary>Gets the protocol version negotiated with the server.</summary>
    public RespProtocol NegotiatedProtocol => _negotiatedProtocol;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisConnection"/> class.
    /// </summary>
    public RedisConnection(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _writer = new RespWriter();
        _reader = new RespReader();
        _lastActivity = DateTime.UtcNow;
    }

    /// <summary>
    /// Connects to the Redis server asynchronously.
    /// </summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));

        if (_connected)
            return;

        try
        {
            using var timeoutCts = new CancellationTokenSource(_settings.ConnectTimeout);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);

            var address = await ResolveAddressAsync(_settings.Host, _settings.AddressFamily, linkedCts.Token).ConfigureAwait(false);

            _socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
                SendTimeout = (int)_settings.SendTimeout.TotalMilliseconds,
                ReceiveTimeout = (int)_settings.ReceiveTimeout.TotalMilliseconds
            };

            await ConnectWithCancellationAsync(_socket, address, _settings.Port, linkedCts.Token).ConfigureAwait(false);

            Stream stream = new NetworkStream(_socket, ownsSocket: false);

            if (_settings.UseSsl)
            {
                var sslStream = new SslStream(
                    stream,
                    leaveInnerStreamOpen: false,
                    _settings.RemoteCertificateValidationCallback);
                var sslHost = _settings.SslHost ?? _settings.Host;

                await sslStream.AuthenticateAsClientAsync(
                        sslHost,
                        _settings.ClientCertificates,
                        SslProtocols.None,
                        checkCertificateRevocation: false)
                    .ConfigureAwait(false);
                stream = sslStream;
            }

            _stream = stream;
            _connected = true;
            _lastActivity = DateTime.UtcNow;

            _negotiatedProtocol = await NegotiateProtocolAsync(ct).ConfigureAwait(false);

            if (_negotiatedProtocol == RespProtocol.Resp2 && !string.IsNullOrEmpty(_settings.Password))
            {
                await AuthenticateAsync(ct).ConfigureAwait(false);
            }

            if (_settings.Database != 0)
            {
                await SelectDatabaseAsync(_settings.Database, ct).ConfigureAwait(false);
            }

            if (!string.IsNullOrEmpty(_settings.ClientName))
            {
                await SetClientNameAsync(_settings.ClientName, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RedisTimeoutException($"Connection to {_settings.Host}:{_settings.Port} timed out");
        }
        catch (Exception ex)
        {
            Cleanup();
            throw new RedisConnectionException($"Failed to connect to {_settings.Host}:{_settings.Port}", ex);
        }
    }

    private static async Task<IPAddress> ResolveAddressAsync(string host, AddressFamily preferredFamily, CancellationToken ct)
    {
        if (IPAddress.TryParse(host, out var directAddress))
            return directAddress;

        var addresses = await Dns.GetHostAddressesAsync(host).ConfigureAwait(false);
        if (addresses.Length == 0)
            throw new RedisConnectionException($"Could not resolve host: {host}");

        if (preferredFamily == AddressFamily.Unspecified)
        {
            return addresses[0];
        }

        var preferred = Array.Find(addresses, a => a.AddressFamily == preferredFamily);
        return preferred ?? addresses[0];
    }

    private static async Task ConnectWithCancellationAsync(Socket socket, IPAddress address, int port, CancellationToken ct)
    {
        using (ct.Register(() => 
        {
            try { socket.Close(); } catch { }
        }))
        {
            try
            {
                await Task.Factory.FromAsync(
                    socket.BeginConnect(address, port, null, null),
                    socket.EndConnect).ConfigureAwait(false);
            }
            catch (ObjectDisposedException) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
            catch (SocketException) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
        }
    }

    /// <summary>
    /// Executes a Redis command and returns the response.
    /// </summary>
    public async Task<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));
        
        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var policy = CommandTimeoutPolicy.Resolve(command, _settings.CommandTimeout);
            using var io = CommandIoTimeout.Create(policy, ct);
            try
            {
                await _writer.WriteCommandAsync(_stream, command, io.Token).ConfigureAwait(false);
                await _stream.FlushAsync(io.Token).ConfigureAwait(false);

                var result = await _reader.ReadAsync(_stream, io.Token).ConfigureAwait(false);
                _lastActivity = DateTime.UtcNow;
                return result;
            }
            catch (OperationCanceledException) when (io.IsTimeout(ct))
            {
                _connected = false;
                throw new RedisTimeoutException("Command timed out");
            }
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost during command execution", ex);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Executes a Redis command with binary arguments.
    /// </summary>
    public async Task<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));
        
        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            using var io = CommandIoTimeout.ForTimeout(_settings.CommandTimeout, ct);
            try
            {
                await _writer.WriteCommandAsync(_stream, command, args, io.Token).ConfigureAwait(false);
                await _stream.FlushAsync(io.Token).ConfigureAwait(false);

                var result = await _reader.ReadAsync(_stream, io.Token).ConfigureAwait(false);
                _lastActivity = DateTime.UtcNow;
                return result;
            }
            catch (OperationCanceledException) when (io.IsTimeout(ct))
            {
                _connected = false;
                throw new RedisTimeoutException("Command timed out");
            }
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost during command execution", ex);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Writes all commands then reads all responses on this connection (true pipelining).
    /// </summary>
    public async Task<RespValue[]> ExecutePipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));

        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        if (commands == null)
            throw new ArgumentNullException(nameof(commands));

        if (commands.Count == 0)
            return Array.Empty<RespValue>();

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var policy = CommandTimeoutPolicy.ResolvePipeline(commands, _settings.CommandTimeout);
            using var io = CommandIoTimeout.Create(policy, ct);
            try
            {
                for (var i = 0; i < commands.Count; i++)
                    await _writer.WriteCommandAsync(_stream, commands[i], io.Token).ConfigureAwait(false);

                await _stream.FlushAsync(io.Token).ConfigureAwait(false);

                var results = new RespValue[commands.Count];
                for (var i = 0; i < commands.Count; i++)
                    results[i] = await _reader.ReadAsync(_stream, io.Token).ConfigureAwait(false);

                _lastActivity = DateTime.UtcNow;
                return results;
            }
            catch (OperationCanceledException) when (io.IsTimeout(ct))
            {
                _connected = false;
                throw new RedisTimeoutException("Pipeline timed out");
            }
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost during pipeline execution", ex);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Writes a command without taking the connection lock or flushing.
    /// For multiplex writer loops that serialize writes themselves and flush in batches.
    /// </summary>
    internal async ValueTask WriteCommandForMultiplexAsync(string[] command, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));
        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        try
        {
            await _writer.WriteCommandAsync(_stream, command, ct).ConfigureAwait(false);
            _lastActivity = DateTime.UtcNow;
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while writing command", ex);
        }
    }

    /// <summary>
    /// Writes a binary-arg command without taking the connection lock or flushing.
    /// </summary>
    internal async ValueTask WriteCommandForMultiplexAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));
        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        try
        {
            await _writer.WriteCommandAsync(_stream, command, args, ct).ConfigureAwait(false);
            _lastActivity = DateTime.UtcNow;
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while writing command", ex);
        }
    }

    /// <summary>Flushes the multiplex write buffer.</summary>
    internal async ValueTask FlushForMultiplexAsync(CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));
        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        try
        {
            await _stream.FlushAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while flushing", ex);
        }
    }

    /// <summary>
    /// Writes a command without reading a response.
    /// Used by pub/sub where replies arrive asynchronously on the read loop.
    /// </summary>
    public async Task WriteCommandAsync(string[] command, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));

        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await _writer.WriteCommandAsync(_stream, command, ct).ConfigureAwait(false);
            await _stream.FlushAsync(ct).ConfigureAwait(false);
            _lastActivity = DateTime.UtcNow;
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while writing command", ex);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Writes a binary-arg command without reading a response (multiplex / pub-sub style).
    /// </summary>
    public async Task WriteCommandAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));

        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        await _lock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await _writer.WriteCommandAsync(_stream, command, args, ct).ConfigureAwait(false);
            await _stream.FlushAsync(ct).ConfigureAwait(false);
            _lastActivity = DateTime.UtcNow;
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while writing command", ex);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Reads the next RESP value from the connection.
    /// Must be called by a single consumer (e.g. the pub/sub listen loop).
    /// </summary>
    public async ValueTask<RespValue> ReadNextAsync(CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisConnection));

        if (!_connected || _stream == null)
            throw new RedisConnectionException("Connection is not established");

        try
        {
            var result = await _reader.ReadAsync(_stream, ct).ConfigureAwait(false);
            _lastActivity = DateTime.UtcNow;
            return result;
        }
        catch (Exception ex) when (ex is IOException || ex is SocketException)
        {
            _connected = false;
            throw new RedisConnectionException("Connection lost while reading", ex);
        }
    }

    private async Task<RespProtocol> NegotiateProtocolAsync(CancellationToken ct)
    {
        if (_settings.PreferredProtocol == RespProtocol.Resp2)
            return RespProtocol.Resp2;

        try
        {
            var hello = BuildHelloCommand();
            var result = await ExecuteAsync(hello, ct).ConfigureAwait(false);

            if (result.IsError)
            {
                if (_settings.PreferredProtocol == RespProtocol.Resp3)
                    throw new RedisConnectionException($"RESP3 required but HELLO failed: {result.GetErrorMessage()}");

                return RespProtocol.Resp2;
            }

            var map = result.AsMap();
            if (map != null && map.TryGetValue("proto", out var proto) && proto.AsInteger() == 3)
                return RespProtocol.Resp3;

            // HELLO succeeded with an array-style reply (some servers) — treat as RESP3
            if (result.Type == RespType.Map || result.Type == RespType.Array)
                return RespProtocol.Resp3;

            if (_settings.PreferredProtocol == RespProtocol.Resp3)
                throw new RedisConnectionException("RESP3 required but server did not negotiate protocol 3");

            return RespProtocol.Resp2;
        }
        catch (RedisConnectionException)
        {
            throw;
        }
        catch (RedisException ex) when (_settings.PreferredProtocol != RespProtocol.Resp3)
        {
            // Unknown command / NOPROTO on older servers
            if (ex.Message.IndexOf("unknown command", StringComparison.OrdinalIgnoreCase) >= 0 ||
                ex.Message.IndexOf("NOPROTO", StringComparison.OrdinalIgnoreCase) >= 0 ||
                ex.Message.IndexOf("HELLO", StringComparison.OrdinalIgnoreCase) >= 0)
            {
                return RespProtocol.Resp2;
            }

            throw;
        }
    }

    private string[] BuildHelloCommand()
    {
        if (string.IsNullOrEmpty(_settings.Password))
            return new[] { "HELLO", "3" };

        var user = string.IsNullOrEmpty(_settings.Username) ? "default" : _settings.Username!;
        return new[] { "HELLO", "3", "AUTH", user, _settings.Password! };
    }

    private async Task AuthenticateAsync(CancellationToken ct)
    {
        RespValue result;
        if (!string.IsNullOrEmpty(_settings.Username))
        {
            result = await ExecuteAsync(new[] { "AUTH", _settings.Username, _settings.Password! }, ct).ConfigureAwait(false);
        }
        else
        {
            result = await ExecuteAsync(new[] { "AUTH", _settings.Password! }, ct).ConfigureAwait(false);
        }
        result.ThrowIfError();
    }

    private async Task SelectDatabaseAsync(int database, CancellationToken ct)
    {
        var result = await ExecuteAsync(new[] { "SELECT", database.ToString() }, ct).ConfigureAwait(false);
        result.ThrowIfError();
    }

    private async Task SetClientNameAsync(string name, CancellationToken ct)
    {
        var result = await ExecuteAsync(new[] { "CLIENT", "SETNAME", name }, ct).ConfigureAwait(false);
        result.ThrowIfError();
    }

    private void Cleanup()
    {
        _connected = false;
        
        try { _stream?.Dispose(); } catch { }
        try { _socket?.Dispose(); } catch { }
        
        _stream = null;
        _socket = null;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        Cleanup();
        _writer.Dispose();
        _reader.Dispose();
        _lock.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (_stream != null)
        {
            try
            {
                await _stream.FlushAsync().ConfigureAwait(false);
            }
            catch { }
        }

        Cleanup();
        _writer.Dispose();
        _reader.Dispose();
        _lock.Dispose();
    }
}
