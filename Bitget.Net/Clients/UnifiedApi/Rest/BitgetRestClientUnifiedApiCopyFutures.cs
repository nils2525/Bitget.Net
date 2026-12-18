using Bitget.Net.Interfaces.Clients.UnifiedApi;
using Bitget.Net.Objects.Models;
using CryptoExchange.Net.Objects;

namespace Bitget.Net.Clients.UnifiedApi
{
    /// <inheritdoc />
    internal class BitgetRestClientUnifiedApiCopyFutures : IBitgetRestClientUnifiedApiCopyFutures
    {
        private readonly BitgetRestClientUnifiedApi _baseClient;

        internal BitgetRestClientUnifiedApiCopyFutures(BitgetRestClientUnifiedApi baseClient)
        {
            _baseClient = baseClient;
        }

        #region Get Trading Pairs

        /// <inheritdoc />
        public async Task<HttpResult<BitgetCopyTradingSymbol[]>> GetTradingPairsAsync(CancellationToken ct = default)
        {
            var request = BitgetUidLimitGuard.GetRequest(HttpMethod.Get, _baseClient.BaseAddress, "/api/v3/copy/futures/trading-pairs", 5);
            var result = await _baseClient.SendAsync<BitgetCopyTradingSymbol[]>(request, null, ct).ConfigureAwait(false);
            return result;
        }

        #endregion

    }
}
