using Shared;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddSingleton<EventPublisher>();
builder.Services.AddHostedService<DemoDataSeeder>();

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI();

// Rejestracja przesyłki: nadanie numeru i publikacja zdarzenia ShipmentRegistered.
app.MapPost("/api/shipments", async (RegisterShipmentRequest req, EventPublisher publisher) =>
{
    if (string.IsNullOrWhiteSpace(req.SenderName) || string.IsNullOrWhiteSpace(req.SenderAddress) ||
        string.IsNullOrWhiteSpace(req.RecipientName) || string.IsNullOrWhiteSpace(req.RecipientAddress))
        return Results.BadRequest(new { error = "Wszystkie pola są wymagane." });

    var number = "PK" + Random.Shared.NextInt64(1_000_000_000, 9_999_999_999);

    await publisher.PublishAsync(new ShipmentEvent(
        Guid.NewGuid(), number, EventTypes.Registered, DateTime.UtcNow,
        req.SenderName, req.SenderAddress, req.RecipientName, req.RecipientAddress));

    return Results.Ok(new { shipmentNumber = number });
});

app.Run();

public record RegisterShipmentRequest(string SenderName, string SenderAddress, string RecipientName, string RecipientAddress);
