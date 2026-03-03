using Azure.Messaging.ServiceBus;
using System.Net;
using System.Net.Mail;
using System.Text.Json;

namespace WorkerService1
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly ServiceBusClient _serviceBusClient;

        private const string QueueName = "email-queue";
        private const string TopicName = "email-topic";
        private const string SubscriptionName = "notifications";

        public Worker(ILogger<Worker> logger, ServiceBusClient serviceBusClient)
        {
            _logger = logger;
            _serviceBusClient = serviceBusClient;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {

            //var topicTask = ConsumeMessageFromTopicAsync(stoppingToken);
            //var queueTask = ConsumeMessageFromQueueAsync(stoppingToken);
            //await Task.WhenAll(topicTask, queueTask);

            await ConsumeMessageFromTopicAsync(stoppingToken);
        }

        private async Task ConsumeMessageFromQueueAsync(CancellationToken ct)
        {
            await using var processor = _serviceBusClient.CreateProcessor(QueueName, new ServiceBusProcessorOptions
            {
                AutoCompleteMessages = false,
                MaxConcurrentCalls = 1 //allows you control concurrency
            });

            //handle incoming messages
            processor.ProcessMessageAsync += args => ProcessMessageAsync(args, "queue");
            processor.ProcessErrorAsync += ProcessErrorAsync;


            //start comsuming messages
            await processor.StartProcessingAsync(ct);

            try
            {
                //do work here
            }
            catch (OperationCanceledException)
            {


            }

            await processor.StopProcessingAsync(ct);
        }

        private async Task ConsumeMessageFromTopicAsync(CancellationToken ct)
        {
            await using var processor = _serviceBusClient.CreateProcessor(TopicName, SubscriptionName, new ServiceBusProcessorOptions
            {
                AutoCompleteMessages = false,
                MaxConcurrentCalls = 1 //allows you control concurrency
            });

            //handle incoming messages
            processor.ProcessMessageAsync += args => ProcessMessageAsync(args, "topic");
            processor.ProcessErrorAsync += ProcessErrorAsync;


            //start comsuming messages
            await processor.StartProcessingAsync(ct);

            try
            {
                //do work here
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException ex)
            {
                _logger.LogError(ex, "Operation was cancelled");

            }

            await processor.StopProcessingAsync(ct);
        }

        //helper method
        private async Task ProcessMessageAsync(ProcessMessageEventArgs args, string source)
        {
            try
            {
                var messageBody = args.Message.Body.ToString();
                var emailMessage = JsonSerializer.Deserialize<EmailMessage>(messageBody);
                if (emailMessage is not null)
                {
                    _logger.LogInformation("Messagebody received");
                    await SendEmailAsync(emailMessage);
                }

                //mark message as complete after processing
                await args.CompleteMessageAsync(args.Message);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing message from {source}", source);
                //release the lock while attempting to process the message
                await args.AbandonMessageAsync(args.Message);
            }
        }

        private Task ProcessErrorAsync(ProcessErrorEventArgs args)
        {
            _logger.LogError(args.Exception, "Error in Service Bus processor: {errorSource}", args.ErrorSource);
            return Task.CompletedTask;
        }


        public async Task SendEmailAsync(EmailMessage em)
        {
            try
            {
                var message = new MailMessage();
                message.From = new MailAddress("");
                message.To.Add(em.ToEmail);
                message.Subject = em.Subject;
                message.Body = em.Body;

                using (var client = new SmtpClient("", 2525)
                {
                    Credentials = new NetworkCredential("", ""),
                    EnableSsl = true // Set to false if your SMTP server doesn't use SSL
                })
                {
                    // Send the email message asynchronously
                    await client.SendMailAsync(message);
                    _logger.LogInformation("Email Sent");

                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error sending email");
            }

        }

    }
}