using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace Shared;

public static class KafkaSettings
{
    public const string Topic = "shipment-events";

    public static string Bootstrap(IConfiguration config) =>
        config["Kafka:BootstrapServers"] ?? "localhost:9092";
}

public static class TopicInitializer
{
    /// <summary>Tworzy temat (3 partycje), jeśli jeszcze nie istnieje. Ponawia próby, gdy Kafka jeszcze wstaje.</summary>
    public static async Task EnsureAsync(string bootstrap, ILogger logger)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();
                await admin.CreateTopicsAsync(
                    new[] { new TopicSpecification { Name = KafkaSettings.Topic, NumPartitions = 3, ReplicationFactor = 1 } },
                    new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
                return;
            }
            catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
            {
                return;
            }
            catch (Exception ex) when (attempt < 10)
            {
                logger.LogWarning("Kafka niedostępna ({Message}), próba {Attempt}/10", ex.Message, attempt);
                await Task.Delay(3000);
            }
        }
    }
}

public sealed class EventPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;

    public EventPublisher(IConfiguration config)
    {
        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = KafkaSettings.Bootstrap(config),
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10000
        }).Build();
    }

    /// <summary>Kluczem wiadomości jest numer przesyłki, więc zdarzenia jednej przesyłki trafiają do jednej partycji i zachowują kolejność.</summary>
    public async Task PublishAsync(ShipmentEvent e, CancellationToken ct = default)
    {
        await _producer.ProduceAsync(
            KafkaSettings.Topic,
            new Message<string, string> { Key = e.ShipmentNumber, Value = JsonSerializer.Serialize(e) },
            ct);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}

/// <summary>
/// Pętla konsumenta: offset jest zatwierdzany dopiero po poprawnym obsłużeniu zdarzenia
/// (at-least-once), więc handlery muszą być idempotentne.
/// </summary>
public abstract class EventConsumer : BackgroundService
{
    private readonly IConfiguration _config;
    private readonly string _groupId;
    private readonly ILogger _logger;

    protected EventConsumer(IConfiguration config, string groupId, ILogger logger)
    {
        _config = config;
        _groupId = groupId;
        _logger = logger;
    }

    protected abstract Task HandleAsync(ShipmentEvent e, CancellationToken ct);

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken ct)
    {
        var bootstrap = KafkaSettings.Bootstrap(_config);
        await TopicInitializer.EnsureAsync(bootstrap, _logger);

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = _groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        }).Build();
        consumer.Subscribe(KafkaSettings.Topic);
        _logger.LogInformation("Konsument {Group} nasłuchuje tematu {Topic}", _groupId, KafkaSettings.Topic);

        while (!ct.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result = null;
            try
            {
                result = consumer.Consume(ct);
                if (result?.Message == null) continue;

                var e = JsonSerializer.Deserialize<ShipmentEvent>(result.Message.Value)!;
                await HandleAsync(e, ct);
                consumer.Commit(result);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Błąd obsługi zdarzenia, ponawiam");
                try { if (result != null) consumer.Seek(result.TopicPartitionOffset); } catch { /* ignoruj */ }
                await Task.Delay(2000, CancellationToken.None);
            }
        }

        consumer.Close();
    }
}
