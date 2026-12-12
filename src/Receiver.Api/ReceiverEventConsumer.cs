using Microsoft.EntityFrameworkCore;
using Shared;

public class ReceiverEventConsumer : EventConsumer
{
    private readonly IServiceScopeFactory _scopes;

    public ReceiverEventConsumer(IConfiguration config, IServiceScopeFactory scopes,
        ILogger<ReceiverEventConsumer> logger) : base(config, "receiver-module", logger)
    {
        _scopes = scopes;
    }

    protected override async Task HandleAsync(ShipmentEvent e, CancellationToken ct)
    {
        using var scope = _scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<ReceiverDb>();

        // Idempotencja: ponownie dostarczone zdarzenie nie dubluje wpisu w historii.
        if (await db.History.AnyAsync(h => h.EventId == e.EventId, ct)) return;

        var (status, description) = e.Type switch
        {
            EventTypes.Registered => ("Registered", "Przesyłka zarejestrowana"),
            EventTypes.PickedUp => ("PickedUp", "Przesyłka odebrana od nadawcy przez kuriera"),
            EventTypes.DeliveryFailed => ("DeliveryFailed", "Nieudana próba doręczenia" + (string.IsNullOrWhiteSpace(e.Note) ? "" : $": {e.Note}")),
            EventTypes.Delivered => ("Delivered", "Przesyłka doręczona"),
            EventTypes.ReturnedToSender => ("ReturnedToSender", "Przesyłka zwrócona do nadawcy po trzech nieudanych próbach"),
            _ => ("Unknown", e.Type)
        };

        db.History.Add(new HistoryEntry
        {
            EventId = e.EventId,
            ShipmentNumber = e.ShipmentNumber,
            Status = status,
            Description = description,
            OccurredAt = e.OccurredAt
        });
        await db.SaveChangesAsync(ct);
    }
}
