using System.Net.WebSockets;
using System.Text;

namespace OpenChannel.DotnetWebSockets
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);
            var app = builder.Build();

            app.UseWebSockets();

            List<WebSocket> sockets = [];
            object socketLock = new object();

            // ENDPOINT 1: Serve the HTML client page
            app.MapGet("/", async context =>
            {
                Console.WriteLine($"[HTTP GET /] Browser requested the main page");

                context.Response.ContentType = "text/html; charset=UTF-8";
                string page = @"<!DOCTYPE html>
                                <html><head><title>WebSocket Chat Demo</title></head><body>
                                <h2>WebSocket Chat Demo</h2>
                                <p>Open multiple tabs to see real-time messaging!</p>
                                <textarea id='output' cols='80' rows='15' readonly></textarea><br/>
                                <input type='text' id='msg' placeholder='Type a message...'/><button onclick='send()'>Send</button>
                                <button onclick='disconnect()'>Disconnect</button>
                                <script>
                                  const output = document.getElementById('output');
                                  let ws;
                                  
                                  function connect() {
                                    // This creates the WebSocket connection to /ws
                                    ws = new WebSocket((location.protocol=='https:'? 'wss':'ws') + '://' + location.host + '/ws');
                                    
                                    ws.onopen = () => {
                                      output.value += '*** WebSocket CONNECTED to /ws endpoint ***\\n';
                                      output.scrollTop = output.scrollHeight;
                                    };
                                    
                                    ws.onmessage = e => {
                                      output.value += 'Received: ' + e.data + '\\n';
                                      output.scrollTop = output.scrollHeight;
                                    };
                                    
                                    ws.onclose = (e) => {
                                      output.value += `*** WebSocket CLOSED (code: ${e.code}, reason: ${e.reason}) ***\\n`;
                                      output.scrollTop = output.scrollHeight;
                                    };
                                    
                                    ws.onerror = (e) => {
                                      output.value += '*** WebSocket ERROR ***\\n';
                                      output.scrollTop = output.scrollHeight;
                                    };
                                  }
                                  
                                  function send() {
                                    const input = document.getElementById('msg');
                                    if(input.value && ws && ws.readyState === WebSocket.OPEN) {
                                      ws.send(input.value);
                                      output.value += 'Sent: ' + input.value + '\\n';
                                      output.scrollTop = output.scrollHeight;
                                      input.value = '';
                                    }
                                  }
                                  
                                  function disconnect() {
                                    if(ws) {
                                      ws.close();
                                    }
                                  }
                                  
                                  // Auto-connect when page loads
                                  connect();
                                  
                                  // Allow sending message with Enter key
                                  document.getElementById('msg').addEventListener('keypress', function(e) {
                                    if(e.key === 'Enter') send();
                                  });
                                </script>
                                </body></html>";
                await context.Response.WriteAsync(page);
            });

            // ENDPOINT 2: Handle WebSocket connections
            app.Map("/ws", async context =>
            {
                Console.WriteLine($"[REQUEST /ws] Received request to /ws endpoint");
                Console.WriteLine($"[REQUEST /ws] Is WebSocket request: {context.WebSockets.IsWebSocketRequest}");

                if (context.WebSockets.IsWebSocketRequest)
                {
                    Console.WriteLine($"[WEBSOCKET] Starting WebSocket handshake...");

                    // This is where the HTTP->WebSocket upgrade happens!
                    using WebSocket webSocket = await context.WebSockets.AcceptWebSocketAsync();

                    Console.WriteLine($"[WEBSOCKET] ✅ WebSocket connection established! State: {webSocket.State}");

                    lock (socketLock) { sockets.Add(webSocket); }
                    Console.WriteLine($"[WEBSOCKET] Total connected clients: {sockets.Count}");

                    var buffer = new byte[1024 * 4];
                    ValueWebSocketReceiveResult result = default;

                    try
                    {
                        // Listen for messages
                        while (webSocket.State == WebSocketState.Open)
                        {
                            Console.WriteLine($"[WEBSOCKET] Waiting for message...");
                            result = await webSocket.ReceiveAsync(buffer.AsMemory(0, buffer.Length), CancellationToken.None);

                            if (result.MessageType == WebSocketMessageType.Close)
                            {
                                Console.WriteLine($"[WEBSOCKET] Client initiated close.");
                                break;
                            }

                            // Handle fragmented messages
                            using var ms = new MemoryStream();
                            ms.Write(buffer, 0, result.Count);
                            while (!result.EndOfMessage)
                            {
                                result = await webSocket.ReceiveAsync(buffer.AsMemory(0, buffer.Length), CancellationToken.None);
                                ms.Write(buffer, 0, result.Count);
                            }

                            string message = Encoding.UTF8.GetString(ms.ToArray());
                            Console.WriteLine($"[WEBSOCKET] 📨 Received message: \"{message}\"");

                            // Broadcast to all other connected clients
                            List<WebSocket> socketsToSend;
                            lock (socketLock)
                            {
                                socketsToSend = sockets.Where(s => s != webSocket && s.State == WebSocketState.Open).ToList();
                            }

                            Console.WriteLine($"[WEBSOCKET] Broadcasting to {socketsToSend.Count} other clients...");

                            var msgBytes = Encoding.UTF8.GetBytes(message);
                            foreach (var sock in socketsToSend)
                            {
                                try
                                {
                                    await sock.SendAsync(msgBytes, WebSocketMessageType.Text, endOfMessage: true, CancellationToken.None);
                                    Console.WriteLine($"[WEBSOCKET] ✅ Message sent to client");
                                }
                                catch (Exception sendEx)
                                {
                                    Console.WriteLine($"[WEBSOCKET] ❌ Error sending to client: {sendEx.Message}");
                                    lock (socketLock) { sockets.Remove(sock); }
                                }
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"[WEBSOCKET] ❌ WebSocket error: {ex.Message}");
                    }
                    finally
                    {
                        // Clean up on disconnect
                        lock (socketLock) { sockets.Remove(webSocket); }
                        Console.WriteLine($"[WEBSOCKET] Client disconnected. Remaining clients: {sockets.Count}");

                        if (webSocket.State != WebSocketState.Closed && webSocket.State != WebSocketState.Aborted)
                        {
                            try
                            {
                                // Clean up on disconnect
                                await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Closing connection", CancellationToken.None);
                                Console.WriteLine("WebSocket disconnected.");
                            }
                            catch (Exception closeEx)
                            {
                                Console.WriteLine($"[WEBSOCKET] Error closing WebSocket: {closeEx.Message}");
                            }
                        }
                    }
                }
                else
                {
                    // This happens if you try to access /ws directly in browser
                    Console.WriteLine($"[HTTP /ws] ❌ Regular HTTP request to /ws endpoint - returning 400 Bad Request");
                    context.Response.StatusCode = 400;
                    await context.Response.WriteAsync("This endpoint only accepts WebSocket connections. Go to / to see the chat interface.");
                }
            });


            Console.WriteLine("-WebSocket demo server starting...");
            Console.WriteLine("-Main page: http://localhost:5283/");
            Console.WriteLine("-WebSocket endpoint: ws://localhost:5283/ws (only accessible via WebSocket handshake)");
            Console.WriteLine();

            app.Run();
        }
    }
}