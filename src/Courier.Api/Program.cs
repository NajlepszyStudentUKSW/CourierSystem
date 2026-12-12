using Microsoft.EntityFrameworkCore;
using Shared;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddDbContext<CourierDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddSingleton<EventPublisher>();
builder.Services.AddHostedService<CourierEventConsumer>();

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI();

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<CourierDb>().Database.EnsureCreated();

// Przesyłki do odebrania od nadawcy
app.MapGet("/api/courier/pickups", (CourierDb db) => ListByStatus(db, CourierStatus.ToPickUp));

// Przesyłki do doręczenia
app.MapGet("/api/courier/deliveries", (CourierDb db) => ListByStatus(db, CourierStatus.ToDeliver));

app.MapPost("/api/courier/shipments/{number}/pickup", (string number, CourierDb db, EventPublisher pub) =>
    Command(number, CourierStatus.ToPickUp, EventTypes.PickedUp, null, db, pub));

app.MapPost("/api/courier/shipments/{number}/deliver", (string number, CourierDb db, EventPublisher pub) =>
    Command(number, CourierStatus.ToDeliver, EventTypes.Delivered, null, db, pub));

app.MapPost("/api/courier/shipments/{number}/fail", (string number, FailDeliveryRequest? req, CourierDb db, EventPublisher pub) =>
    Command(number, CourierStatus.ToDeliver, EventTypes.DeliveryFailed, req?.Reason, db, pub));

app.Run();

static async Task<IResult> ListByStatus(CourierDb db, string status) =>
    Results.Ok(await db.Shipments.AsNoTracking().Where(s => s.Status == status).OrderBy(s => s.Number).ToListAsync());

// Komenda kuriera: walidacja względem lokalnej projekcji, a następnie publikacja zdarzenia (202 Accepted).
// Stan w projekcji zmieni się dopiero po skonsumowaniu zdarzenia z Kafki.
static async Task<IResult> Command(string number, string requiredStatus, string eventType, string? note,
    CourierDb db, EventPublisher publisher)
{
    var shipment = await db.Shipments.AsNoTracking().FirstOrDefaultAsync(s => s.Number == number);
    if (shipment == null)
        return Results.NotFound(new { error = $"Nie znaleziono przesyłki {number}." });
    if (shipment.Status != requiredStatus)
        return Results.Conflict(new { error = $"Przesyłka ma status {shipment.Status}, wymagany {requiredStatus}." });

    await publisher.PublishAsync(new ShipmentEvent(Guid.NewGuid(), number, eventType, DateTime.UtcNow, Note: note));
    return Results.Accepted(value: new { shipmentNumber = number, publishedEvent = eventType });
}

public record FailDeliveryRequest(string? Reason);
