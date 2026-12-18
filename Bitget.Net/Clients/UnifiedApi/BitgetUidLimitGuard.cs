using CryptoExchange.Net.Objects;
using CryptoExchange.Net.RateLimiting;
using CryptoExchange.Net.RateLimiting.Guards;
using CryptoExchange.Net.RateLimiting.Interfaces;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

namespace Bitget.Net.Clients.UnifiedApi
{
    // Bitget UTA FAQ Q8/Q9: one quota per endpoint and UID, shared by REST and WebSocket.
    // https://www.bitget.com/docs/uta/faq
    internal sealed class BitgetUidLimitGuard : IRateLimitGuard
    {
        private static readonly ConcurrentDictionary<(string Host, HttpMethod Method, string Path), RequestDefinition> _definitions = new();
        private static readonly TimeSpan _period = TimeSpan.FromSeconds(1);
        private static readonly ConcurrentDictionary<(string Host, string Uid), string> _primaryKeys = new();
        private static readonly ConcurrentDictionary<(string Host, string Key), string> _linkedKeys = new();
        private readonly ConcurrentDictionary<string, Window> _keys = new();
        private readonly int _limit;

        public string Name => "BitgetUidLimitGuard";
        public string Description => $"Limit of {_limit} per second per endpoint and UID";

        internal BitgetUidLimitGuard(int limit) => _limit = limit;

        internal static RequestDefinition GetRequest(HttpMethod method, string host, string path, int limit)
            => _definitions.GetOrAdd((host, method, path), key => new RequestDefinition(key.Host, key.Path, key.Method)
            {
                Authenticated = true,
                Weight = 1,
                RateLimitGate = BitgetExchange.RateLimiter.Overall,
                LimitGuard = new BitgetUidLimitGuard(limit)
            });

        // Learn the UID from existing authenticated calls. Until then isolate each API key.
        internal static void Register(string host, string? apiKey, string? uid)
        {
            if (string.IsNullOrEmpty(apiKey) || string.IsNullOrWhiteSpace(uid) || uid == "0")
                return;

            // Keep the first key's active windows, including calls made before discovery.
            var primary = _primaryKeys.GetOrAdd((host, uid!), apiKey!);
            if (apiKey != primary)
                _linkedKeys[(host, apiKey!)] = primary;
        }

        public LimitCheck Check(RateLimitItemType type, RequestDefinition definition, string? apiKey, int requestWeight, string? keySuffix, double allowedRateRatio)
        {
            // The common rate limit gate serializes Check and ApplyWeight. Bind here so an
            // account lookup finishing between them cannot charge a different window.
            var key = apiKey ?? string.Empty;
            var primary = _linkedKeys.TryGetValue((definition.BaseAddress, key), out var linked) ? linked : key;
            if (!_keys.TryGetValue(primary, out var window))
                _keys[primary] = window = new Window(_limit);
            if (key != primary)
                _keys[key] = window;

            var local = window.Local.Check(type, definition, null, requestWeight, keySuffix, allowedRateRatio);
            lock (window)
            {
                var delay = _period - window.SinceReport.Elapsed;
                if (window.SinceReport.IsRunning && delay > local.Delay && _limit - window.Remaining + requestWeight > _limit * allowedRateRatio)
                    return LimitCheck.Needed(delay, _limit, _period, _limit - window.Remaining);
            }
            return local;
        }

        public RateLimitState ApplyWeight(RateLimitItemType type, RequestDefinition definition, string? apiKey, int requestWeight, string? keySuffix)
        {
            var window = _keys[apiKey ?? string.Empty];
            lock (window)
            {
                if (window.SinceReport.IsRunning && window.SinceReport.Elapsed < _period)
                    window.Remaining = Math.Max(0, window.Remaining - requestWeight);
            }
            return window.Local.ApplyWeight(type, definition, null, requestWeight, keySuffix);
        }

        public void Reset(RateLimitItemType type, RequestDefinition definition, string? apiKey, string? keySuffix, int? amount)
        {
            if (_keys.TryGetValue(apiKey ?? string.Empty, out var window))
                window.Local.Reset(type, definition, null, keySuffix, amount);
        }

        internal void Observe(string? apiKey, string? value)
        {
            if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var remaining)
                || remaining >= _limit || !_keys.TryGetValue(apiKey ?? string.Empty, out var window))
                return;

            // Replies may arrive out of order. Only tighten the current allowance, and
            // expire it after one second because Bitget supplies no reset timestamp.
            lock (window)
            {
                if (window.SinceReport.IsRunning && window.SinceReport.Elapsed < _period && remaining >= window.Remaining)
                    return;

                window.Remaining = remaining;
                window.SinceReport.Restart();
            }
        }

        private sealed class Window(int limit)
        {
            public SingleLimitGuard Local { get; } = new(limit, _period, RateLimitWindowType.Sliding);
            public Stopwatch SinceReport { get; } = new();
            public int Remaining;
        }
    }
}
