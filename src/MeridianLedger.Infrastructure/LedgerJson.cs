using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using MeridianLedger.Core.Domain;

namespace MeridianLedger.Infrastructure;

public static class LedgerJson
{
    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = null,
        Converters = { new JsonStringEnumConverter() }
    };

    public static string ComputeRequestHash(StartSettlementRequest req)
    {
        string raw = $"{req.PayerAccountId.Trim()}|{req.MerchantAccountId.Trim()}|{req.AmountKurus}|{req.FeeKurus}";
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }
}
