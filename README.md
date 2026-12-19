# Meridian Ledger

Dağıtık çift taraflı muhasebe, Transactional Outbox, Saga orkestrasyonu, Dead-Letter Queue (DLQ), TokenBucket hız sınırlama ve Circuit Breaker içeren .NET 10 finansal takas motoru.

![Meridian Ledger Dağıtık Takas Konsolu](docs/telemetry-console.png)

## Neden bu mimari

Çoklu serviste çift harcama ve yarım kalan transfer riskini engellemek için her işlem integer kuruş (`long`) hassasiyetinde, borç-alacak toplamı sıfır (`Sum(BalanceKurus) == 0`) kuralıyla yürütülür:

1. **Atomik Rezervasyon + Outbox (`StartSettlementSaga`)**: Gönderici cüzdanından düşülen tutar aynı veritabanı transaction'ı içinde `ESCROW-CLEARING` emanetine alınır, yevmiye satırı yazılır ve `OutboxMessages` kuyruğuna kayıt düşülür. Aynı `Idempotency-Key` tekrar gönderildiğinde önbellekten yanıt döner; farklı tutarla yeniden kullanılırsa HTTP `409` verilir.
2. **PostgreSQL `SKIP LOCKED` & Redis Streams Relay**: `PostgresLedgerStore`, eşzamanlı `OutboxRelay` çalışanlarının aynı satırı çift çekmesini engellemek için `FOR UPDATE SKIP LOCKED` ve kira süresi kullanır; olayları Redis Streams (`XADD`/`XREADGROUP`) üzerinden tüketiciye aktarır.
3. **İdempotent Tüketici (`InboxProcessed`) ve Telafi (Compensation)**: Tüketici her mesajı `(MessageId, ConsumerName)` kaydıyla tekilleştirir. Karşı banka onaylarsa tutar üye işyerine ve komisyon hesabına aktarılır; reddederse `CircuitBreaker` tetiklenir, erken işlemler `SAGA_COMPENSATION_REFUND` yevmiyesiyle göndericiye iade edilir ve sonrakiler üstel geri çekilme (exponential backoff) sonrası DLQ'ya ayrılır.
4. **Dağıtık Hız Sınırlama ve Gözlemlenebilirlik**: Redis Lua betiğiyle atomik TokenBucket (`HTTP 429`), `/metrics` Prometheus çıktısı ve `p50/p95/p99` gecikme histogramı sunar.

Yerel makinede kurulumsuz çalışmak için varsayılan olarak SQLite WAL ve süreç içi kuyruğa geçer; `MERIDIAN_PG_CONN` ve `MERIDIAN_REDIS_CONN` verildiğinde (veya `docker compose up --build` ile) doğrudan PostgreSQL 16 + Redis 7 + ayrık `MeridianLedger.Relay` mimarisine geçer.

## Projeler

* `src/MeridianLedger.Core`: Çift taraflı defter kontratları, `CircuitBreaker`, `LatencyRingBuffer` ve `InMemoryTokenBucketRateLimiter`.
* `src/MeridianLedger.Infrastructure`: `PostgresLedgerStore` (`FOR UPDATE SKIP LOCKED`), `SqliteLedgerStore`, `RedisLuaRateLimiter`, `RedisStreamEventBus` ve `OutboxRelayCoordinator`.
* `src/MeridianLedger.Api`: JWT (`Admin` / `Operator`) korumalı API, `/metrics` ucu ve `http://127.0.0.1:5155` telemetri/kaos paneli.
* `src/MeridianLedger.Relay`: API'den bağımsız çalışan ayrı arka plan outbox aktarım ve tüketim servisi.
* `src/MeridianLedger.Bench`: 16 eşzamanlı istemciyle gerçek RPS, `p50/p95/p99` gecikme ve sıfır toplam muhasebe denkliğini ölçen yük testi aracı.
* `tests/MeridianLedger.Tests`: Eşzamanlı yarış, idempotency çatışması, banka kesintisinde otomatik Saga telafisi, DLQ replay, JWT/429 ve gerçek PostgreSQL 16 + Redis 7 testleri (`7` xUnit testi).

## Çalıştırma ve yük testi

Kontrol konsolunu başlatmak için [Start-Console.bat](Start-Console.bat) dosyasını veya şu komutu kullanabilirsiniz:

```powershell
dotnet run --project src/MeridianLedger.Api/MeridianLedger.Api.csproj -c Release
```

Açık API üzerinde eşzamanlı yük ve bakiye denkliği testi koşmak için [Start-Bench.bat](Start-Bench.bat):

```powershell
dotnet run --project src/MeridianLedger.Bench/MeridianLedger.Bench.csproj -c Release -- http://127.0.0.1:5155 400 16
```

Windows 11 yerel SQLite WAL modunda `400` eşzamanlı (`Concurrency=16`) istek için ölçülen çıktı (`~848 - 982 req/sec`, 0 hata, `TotalSystemKurus=0`, `Conserved=True`). PostgreSQL 16 + Redis 7 + ayrık Relay konteynerleriyle başlatmak için:

```powershell
docker compose up --build
```

Demo konsolu varsayılan `admin` / `MeridianLedger!2026` ve `operator` / `MeridianOp!2026` bilgilerini kullanır; üretim ortamında `MERIDIAN_LEDGER_JWT_KEY` tanımlanmalıdır.
