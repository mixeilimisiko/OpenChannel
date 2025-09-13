
using Microsoft.AspNetCore.SignalR;

namespace OpenChannel.SignalR
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            builder.Services.AddSignalR(options =>
            {
                // Configure SignalR options if needed
                options.EnableDetailedErrors = true; 
            });

            var app = builder.Build();


            app.MapGet("/", async context =>
            {
                context.Response.ContentType = "text/html; charset=UTF-8";
                string page = @"<!DOCTYPE html>
                                <html><head><title>SignalR Chat</title></head>
                                <body>
                                <h2>SignalR Chat (Layer 3)</h2>
                                <div id=""status"">Connecting...</div>
                                <textarea id=""messages"" cols=""60"" rows=""10"" readonly></textarea><br/>
                                <input type=""text"" id=""messageInput""/><button onclick=""send()"">Send</button>
                                <script src=""https://cdnjs.cloudflare.com/ajax/libs/microsoft-signalr/7.0.5/signalr.min.js""></script>
                                <script>
                                  const status = document.getElementById('status');
                                  const messages = document.getElementById('messages');
                                  const connection = new signalR.HubConnectionBuilder()
                                                          .withUrl('/chatHub')
                                                          .withAutomaticReconnect()
                                                          .build();
                                  connection.on('ReceiveMessage', (msg) => {
                                    messages.value += msg + '\\n';
                                  });
                                  connection.onreconnecting(() => {
                                    status.textContent = 'Reconnecting...';
                                  });
                                  connection.onreconnected(() => {
                                    status.textContent = 'Connected';
                                  });
                                  connection.start().then(() => {
                                    status.textContent = 'Connected';
                                    console.log('SignalR connected.');
                                  }).catch(err => {
                                    status.textContent = 'Error: ' + err;
                                    console.error(err);
                                  });
                                  function send() {
                                    const input = document.getElementById('messageInput');
                                    if(input.value) {
                                      // Call the SendMessage method on the server
                                      connection.send('SendMessage', input.value).catch(err => console.error(err));
                                      // Optimistically append our message (it will also come through ReceiveMessage)
                                      messages.value += '(you): ' + input.value + '\\n';
                                      input.value = '';
                                    }
                                  }
                                </script>
                                </body></html>";
                await context.Response.WriteAsync(page);
            });

            // Map SignalR hubs
            app.MapHub<ChatHub>("/chatHub");

            app.Run();
        }
    }

    public class ChatHub : Hub
    {
        public async Task SendMessage(string message)
        {
            // Broadcast the message to all other clients
            await Clients.Others.SendAsync("ReceiveMessage", $"{Context.ConnectionId.Substring(0, 5)}: {message}");
            // Option: use Clients.All.SendAsync to send to sender as well.
        }
    }
}
