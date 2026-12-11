using Shared;

/// <summary>
/// Dane startowe: przy starcie publikuje 3 zdarzenia ShipmentRegistered.
/// EventId jest deterministyczny, więc kolejne uruchomienia nie tworzą duplikatów
/// (konsumenci odrzucają zdarzenia o znanym EventId).
/// </summary>
public class DemoDataSeeder : BackgroundService
{
    private static readonly (string Number, string SenderName, string SenderAddress, string RecipientName, string RecipientAddress)[] Samples =
    {
        ("PK0000000001", "Sklep Alfa", "ul. Prosta 1, Warszawa", "Jan Kowalski", "ul. Długa 10, Kraków"),
        ("PK0000000002", "Sklep Alfa", "ul. Prosta 1, Warszawa", "Anna Nowak", "ul. Krótka 5, Gdańsk"),
        ("PK0000000003", "Księgarnia Beta", "ul. Leśna 7, Poznań", "Piotr Zieliński", "ul. Polna 3, Wrocław"),
    };

    private readonly EventPublisher _publisher;
    private readonly IConfiguration _config;
    private readonly ILogger<DemoDataSeeder> _logger;

    public DemoDataSeeder(EventPublisher publisher, IConfiguration config, ILogger<DemoDataSeeder> logger)
    {
        _publisher = publisher;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        if (!_config.GetValue("Seed:Enabled", true)) return;

        await TopicInitializer.EnsureAsync(KafkaSettings.Bootstrap(_config), _logger);

        foreach (var s in Samples)
        {
            await _publisher.PublishAsync(new ShipmentEvent(
                DeterministicGuid.From($"seed:{s.Number}:registered"), s.Number, EventTypes.Registered, DateTime.UtcNow,
                s.SenderName, s.SenderAddress, s.RecipientName, s.RecipientAddress), ct);
        }
        _logger.LogInformation("Opublikowano {Count} przesyłek demonstracyjnych", Samples.Length);
    }
}
