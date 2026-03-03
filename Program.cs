using Azure.Messaging.ServiceBus;
using Serilog;
using Serilog.Events;
using WorkerService1;

var builder = Host.CreateApplicationBuilder(args);
var configuration = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
    .AddEnvironmentVariables()
    .Build();

Log.Logger = new LoggerConfiguration()
    .MinimumLevel.Information()
    .MinimumLevel.Override("Microsoft", LogEventLevel.Warning)
    .MinimumLevel.Override("System", LogEventLevel.Warning)
    .Enrich.FromLogContext()
    .WriteTo.ApplicationInsights(builder.Configuration["APPLICATIONINSIGHTS_CONNECTION_STRING"], TelemetryConverter.Traces)
    .CreateLogger();

// Add Serilog as the logging provider
builder.Services.AddLogging(loggingBuilder =>
{
    loggingBuilder.ClearProviders();
    loggingBuilder.AddSerilog(dispose: true);
});

builder.Services.AddHostedService<Worker>();

builder.Services.AddSingleton<ServiceBusClient>(sp =>
{
    string? serviceBusConnectionString = builder.Configuration["AzureServiceBusConnection"];
    if (string.IsNullOrEmpty(serviceBusConnectionString))
        throw new InvalidOperationException("ServiceBusConnection configuration value is missing.");
    return new ServiceBusClient(serviceBusConnectionString);
});

var host = builder.Build();
host.Run();
