using Microsoft.EntityFrameworkCore;
using Shared;

public class CourierEventConsumer : EventConsumer
{
    public const int MaxDeliveryAttempts = 3;

    private readonly IServiceScopeFactory _scopes;
    private readonly EventPublisher _publisher;

    public CourierEventConsumer(IConfiguration config, IServiceScopeFactory scopes, EventPublisher publisher,
        ILogger<CourierEventConsumer> logger) : base(config, "courier-module", logger)
    {
        _scopes = scopes;
        _publisher = publisher;
    }

    protected override async Task HandleAsync(ShipmentEvent e, CancellationToken ct)
    {
        using var scope = _scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<CourierDb>();

        // Idempotencja: to samo zdarzenie nie zmienia stanu ani nie zlicza próby drugi raz.
        if (await db.ProcessedEvents.AnyAsync(p => p.EventId == e.EventId, ct)) return;

        var shipment = await db.Shipments.FindAsync(new object[] { e.ShipmentNumber }, ct);

        if (e.Type == EventTypes.Registered)
        {
            if (shipment == null)
                db.Shipments.Add(new CourierShipment
                {
                    Number = e.ShipmentNumber,
                    SenderName = e.SenderName ?? "",
                    SenderAddress = e.SenderAddress ?? "",
                    RecipientName = e.RecipientName ?? "",
                    RecipientAddress = e.RecipientAddress ?? "",
                    Status = CourierStatus.ToPickUp
                });
        }
        else if (shipment != null)
        {
            await ApplyAsync(shipment, e, ct);
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = e.EventId });
        await db.SaveChangesAsync(ct); // projekcja i zapis EventId w jednej transakcji
    }

    private async Task ApplyAsync(CourierShipment s, ShipmentEvent e, CancellationToken ct)
    {
        switch (e.Type)
        {
            case EventTypes.PickedUp when s.Status == CourierStatus.ToPickUp:
                s.Status = CourierStatus.ToDeliver;
                break;

            case EventTypes.Delivered when s.Status == CourierStatus.ToDeliver:
                s.Status = CourierStatus.Delivered;
                break;

            case EventTypes.DeliveryFailed when s.Status == CourierStatus.ToDeliver && s.FailedAttempts < MaxDeliveryAttempts:
                s.FailedAttempts++;
                if (s.FailedAttempts == MaxDeliveryAttempts)
                {
                    // Deterministyczny EventId: ponowne przetworzenie po awarii wyśle to samo zdarzenie,
                    // które odbiorcy odrzucą jako duplikat.
                    await _publisher.PublishAsync(new ShipmentEvent(
                        DeterministicGuid.From($"{s.Number}:returned"), s.Number, EventTypes.ReturnedToSender,
                        DateTime.UtcNow, Note: $"Trzecia nieudana próba doręczenia"), ct);
                }
                break;

            case EventTypes.ReturnedToSender:
                s.Status = CourierStatus.Returned;
                break;
        }
    }
}
