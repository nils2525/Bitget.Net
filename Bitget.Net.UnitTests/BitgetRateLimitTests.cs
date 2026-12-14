using Bitget.Net.Clients;
using Bitget.Net.Enums.Uta;
using Bitget.Net.Enums.V2;
using Bitget.Net.Objects.Models;
using Bitget.Net.Objects.Options;
using CryptoExchange.Net.Clients;
using CryptoExchange.Net.Objects;
using CryptoExchange.Net.Objects.Sockets;
using CryptoExchange.Net.RateLimiting;
using CryptoExchange.Net.Sockets.Default;
using CryptoExchange.Net.Sockets.Default.Interfaces;
using CryptoExchange.Net.Testing.Implementations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using NUnit.Framework;
using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Bitget.Net.UnitTests
{
    [TestFixture]
    public class BitgetRateLimitTests
    {
        private static readonly BitgetEnvironment _environment = BitgetEnvironment.CreateCustom("UnitTest", "https://rest.invalid", "wss://socket.invalid");

        [Test]
        public async Task GeneralDomainSharesEightThousandRequestsAcrossKeys()
        {
            var gate = new BitgetRateLimiters().Overall;
            var request = new RequestDefinition(_environment.RestBaseAddress, "/api/v3/trade/place-order", HttpMethod.Post);
            var first = await gate.ProcessAsync(NullLogger.Instance, 1, RateLimitItemType.Request, request,
                "key-a", 8000, RateLimitingBehaviour.Fail, null, 1, default);
            var second = await gate.ProcessAsync(NullLogger.Instance, 2, RateLimitItemType.Request, request,
                "key-b", 1, RateLimitingBehaviour.Fail, null, 1, default);
            Assert.That(first.Success, Is.True);
            Assert.That(second.Error, Is.TypeOf<ClientRateLimitError>());
        }

        [Test]
        public async Task OrderAndCountdownLimitsAreIndependentPerKeyUntilUidIsKnown()
        {
            using var handler = new Handler();
            using var http = new HttpClient(handler);
            using var first = CreateClient(http);
            using var second = CreateClient(http);
            for (var i = 0; i < 10; i++)
                Assert.That((await Place(first)).Success, Is.True);

            Assert.That((await Place(first)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That((await Place(second)).Success, Is.True);
            Assert.That((await first.UnifiedApi.Trading.CancelOrderAsync("123")).Success, Is.True);
            Assert.That((await first.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Success, Is.True);
            Assert.That((await first.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That((await second.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Success, Is.True);
            Assert.That(handler.Count, Is.EqualTo(14));
        }

        [Test]
        public async Task InfoAndSettingsBindDifferentKeysToOneUidWithoutExtraRequests()
        {
            using var handler = new Handler();
            using var http = new HttpClient(handler);
            using var first = CreateClient(http);
            using var second = CreateClient(http);
            using var other = CreateClient(http);
            Assert.That((await first.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Success, Is.True);
            Assert.That((await first.UnifiedApi.Account.GetAccountInfoAsync()).Success, Is.True);
            Assert.That((await second.UnifiedApi.Account.GetAccountConfigAsync()).Success, Is.True);
            handler.Uid++;
            Assert.That((await other.UnifiedApi.Account.GetAccountInfoAsync()).Success, Is.True);

            Assert.That((await second.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That((await other.UnifiedApi.Trading.CountdownCancelAllAsync(TimeSpan.Zero)).Success, Is.True);
            Assert.That(handler.Count, Is.EqualTo(5));
        }

        [Test]
        public async Task AccountInfoAndWithdrawalHistoryEnforceTheirDocumentedLimits()
        {
            using var handler = new Handler();
            using var http = new HttpClient(handler);
            using var client = CreateClient(http);
            var account = client.UnifiedApi.Account;
            for (var i = 0; i < 5; i++)
                Assert.That((await account.GetAccountInfoAsync()).Success, Is.True);

            Assert.That((await account.GetAccountInfoAsync()).Error, Is.TypeOf<ClientRateLimitError>());
            for (var i = 0; i < 10; i++)
                Assert.That((await account.GetWithdrawalRecordsAsync()).Success, Is.True);

            Assert.That((await account.GetWithdrawalRecordsAsync()).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That(handler.Count, Is.EqualTo(15));
        }

        [Test]
        public async Task RemainingOnlyTightensTheCurrentEndpointAndExpires()
        {
            using var handler = new Handler { Remaining = "1" };
            using var http = new HttpClient(handler);
            using var client = CreateClient(http);
            using var other = CreateClient(http);
            Assert.That((await Place(client)).Success, Is.True);
            handler.Remaining = "9"; // A delayed response must not restore the already consumed allowance.
            Assert.That((await Place(client)).Success, Is.True);
            Assert.That((await Place(client)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That((await client.UnifiedApi.Trading.CancelOrderAsync("123")).Success, Is.True);
            Assert.That((await Place(other)).Success, Is.True);
            await Task.Delay(TimeSpan.FromMilliseconds(1100));
            Assert.That((await Place(client)).Success, Is.True);
        }

        [Test]
        public async Task WaitingOnAnExhaustedQuotaCanBeCancelledWithoutSending()
        {
            using var handler = new Handler { Remaining = "0" };
            using var http = new HttpClient(handler);
            using var client = CreateClient(http, behaviour: RateLimitingBehaviour.Wait);
            Assert.That((await client.UnifiedApi.Trading.CancelOrderAsync("123")).Success, Is.True);

            using var stop = new CancellationTokenSource();
            var pending = client.UnifiedApi.Trading.CancelOrderAsync("456", ct: stop.Token);
            stop.Cancel();
            Assert.That((await pending).Error, Is.TypeOf<CancellationRequestedError>());
            Assert.That(handler.Count, Is.EqualTo(1));
        }

        [TestCase("-1")]
        [TestCase("invalid")]
        [TestCase("999")]
        public async Task InvalidOrHigherFeedbackCannotChangeLocalCap(string remaining)
        {
            using var handler = new Handler { Remaining = remaining };
            using var http = new HttpClient(handler);
            using var client = CreateClient(http);
            for (var i = 0; i < 10; i++)
                Assert.That((await Place(client)).Success, Is.True);

            Assert.That((await Place(client)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That(handler.Count, Is.EqualTo(10));
        }

        [Test]
        public async Task SocketAndRestShareOrderAllowanceInBothDirections()
        {
            using var handler = new Handler { Remaining = "0" };
            using var http = new HttpClient(handler);
            var key = Guid.NewGuid().ToString();
            using var rest = CreateClient(http, key);
            using var socket = new BitgetSocketClient(options =>
            {
                options.Environment = _environment;
                options.ApiCredentials = new(key, "secret", "passphrase");
                options.RateLimitingBehaviour = RateLimitingBehaviour.Fail;
            });

            var factory = new Mock<IWebsocketFactory>();
            factory.Setup(f => f.CreateWebsocket(It.IsAny<ILogger>(), It.IsAny<SocketConnection>(), It.IsAny<WebSocketParameters>()))
                .Returns((ILogger _, SocketConnection connection, WebSocketParameters _) =>
                {
                    var transport = new TestSocket("wss://socket.invalid/v3/ws/private") { Connection = connection };
                    transport.OnMessageSend += frame =>
                    {
                        using var data = JsonDocument.Parse(frame);
                        if (data.RootElement.GetProperty("op").GetString() == "login")
                        {
                            transport.InvokeMessage("""{"event":"login","code":0}""");
                            return;
                        }
                        var id = data.RootElement.GetProperty("id").GetString();
                        transport.InvokeMessage($$"""{"event":"trade","id":"{{id}}","topic":"place-order","code":"00000","remaining":"0","args":[{"orderId":"123"}]}""");
                    };
                    return transport;
                });
            ((SocketApiClient)socket.UnifiedApi).SocketFactory = factory.Object;

            var result = await socket.UnifiedApi.PlaceOrderAsync(ProductCategory.Spot, "BTCUSDT", OrderSide.Buy, OrderType.Limit, 1, 50);
            Assert.That(result.Success, Is.True, result.Error?.ToString());
            Assert.That((await Place(rest)).Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That((await rest.UnifiedApi.Trading.CancelOrderAsync("123")).Success, Is.True);
            var cancel = await socket.UnifiedApi.CancelOrderAsync(ProductCategory.Spot, "BTCUSDT", "123");
            Assert.That(cancel.Error, Is.TypeOf<ClientRateLimitError>());
            Assert.That(handler.Count, Is.EqualTo(1));
        }

        private static BitgetRestClient CreateClient(HttpClient http, string key = null, RateLimitingBehaviour behaviour = RateLimitingBehaviour.Fail)
            => new(http, NullLoggerFactory.Instance, Options.Create(new BitgetRestOptions
            {
                Environment = _environment,
                ApiCredentials = new(key ?? Guid.NewGuid().ToString(), "secret", "passphrase"),
                AutoTimestamp = false,
                RateLimitingBehaviour = behaviour
            }));

        private static Task<HttpResult<BitgetUaOrderResult>> Place(BitgetRestClient client)
            => client.UnifiedApi.Trading.PlaceOrderAsync(ProductCategory.Spot, "BTCUSDT", OrderSide.Buy, OrderType.Limit, 1, 50);

        private sealed class Handler : HttpMessageHandler
        {
            public int Count { get; private set; }
            public string Remaining { get; set; }
            public int Uid { get; set; } = Random.Shared.Next(1, int.MaxValue);

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Count++;
                var data = request.RequestUri.AbsolutePath switch
                {
                    "/api/v3/account/info" => $$"""{"userId":"{{Uid}}"}""",
                    "/api/v3/account/settings" => $$"""{"uid":"{{Uid}}"}""",
                    "/api/v3/account/withdrawal-records" => "[]",
                    "/api/v3/trade/countdown-cancel-all" => "null",
                    _ => """{"orderId":"123"}"""
                };
                var response = new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent($$"""{"code":"00000","msg":"success","requestTime":1760000000000,"data":{{data}} }""", Encoding.UTF8, "application/json")
                };
                if (Remaining != null)
                    response.Headers.Add("X-MBX-USED-REMAIN-LIMIT", Remaining);
                return Task.FromResult(response);
            }
        }
    }
}
