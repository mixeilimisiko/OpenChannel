using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace OpenChannel.RawTCP
{
    internal class Program
    {
        static List<TcpClient> clients = [];
        static object clientsLock = new();  // Lock for thread-safe access

        static void Main(string[] args)
        {
            TcpListener listener = new TcpListener(System.Net.IPAddress.Any, 8080);
            listener.Start();
            Console.WriteLine("Server started on port 8080. Waiting for connections...");

            while (true)
            {
                TcpClient client = listener.AcceptTcpClient();

                Console.WriteLine("Client connected: " + client.Client.RemoteEndPoint);

                Task.Run(() => HandleClient(client));
            }
        }

        static void HandleClient(TcpClient client)
        {
            NetworkStream stream = client.GetStream();

            // 1. Read the HTTP Upgrade request from the client

            string request = ReadHttpRequest(stream);
            if (request == null)
            {
                Console.WriteLine("Failed to read handshake request");
                client.Close();
                return;
            }

            if (Regex.IsMatch(request, "^GET", RegexOptions.IgnoreCase)
                && request.Contains("Upgrade: websocket"))
            {
                // 2. Parse the Sec-WebSocket-Key from the request headers
                string secKey = Regex.Match(request, "Sec-WebSocket-Key: (.*)").Groups[1].Value.Trim();

                // 3. Compute Sec-WebSocket-Accept
                string magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
                string secAccept;
                using (SHA1 sha1 = SHA1.Create())
                {
                    byte[] hash = sha1.ComputeHash(Encoding.ASCII.GetBytes(secKey + magic));
                    secAccept = Convert.ToBase64String(hash);
                }
                // 4. Send the upgrade response
                string response = "HTTP/1.1 101 Switching Protocols\r\n" +
                                   "Upgrade: websocket\r\n" +
                                   "Connection: Upgrade\r\n" +
                                   "Sec-WebSocket-Accept: " + secAccept + "\r\n" +
                                   "\r\n";
                byte[] responseBytes = Encoding.UTF8.GetBytes(response);
                stream.Write(responseBytes, 0, responseBytes.Length);

                Console.WriteLine("Handshake successful with client.");

                lock (clientsLock)
                {
                    clients.Add(client);
                }

                // 5. Enter message receive loop (WebSocket frames)
                ReceiveLoop(client, stream);

            }
            else
            {
                // Not a WebSocket handshake request – maybe serve a test page or reject
                if (request.StartsWith("GET") && request.Contains("HTTP/1.1"))
                {
                    // Serve a simple HTML page for testing (client will use WebSocket JS API)
                    string htmlPage = GetTestPageHtml(); // (defined below)
                    string httpResponse =
                        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=UTF-8\r\n" +
                        $"Content-Length: {Encoding.UTF8.GetByteCount(htmlPage)}\r\n\r\n" +
                        htmlPage;
                    byte[] bytes = Encoding.UTF8.GetBytes(httpResponse);
                    stream.Write(bytes, 0, bytes.Length);
                    Console.WriteLine("Served test page to client.");
                }

                client.Close();
            }
        }

        static void ReceiveLoop(TcpClient client, NetworkStream stream)
        {
            try
            {
                byte[] header = new byte[2];
                while (true)
                {
                    // Read the 2-byte header (blocking until 2 bytes reveived or connection closes)
                    if (!ReadExact(stream, header, 2))
                    {
                        Console.WriteLine("Client disconnected.");
                        break;
                    }
                    byte b0 = header[0];
                    byte b1 = header[1];

                    bool fin = (b0 & 0x80) != 0;            // FIN bit (0x80 is 1000 0000)
                    int opcode = b0 & 0x0F;                 // low 4 bits
                    bool mask = (b1 & 0x80) != 0;           // Mask bit
                    ulong payloadLen = (ulong)(b1 & 0x7F);  // Payload length, lower 7 bits of second byte

                    if (opcode == 0x8) // Close frame
                    {
                        Console.WriteLine("Received close frame from client.");
                        break; // Exit loop to close connection
                    }

                    if (payloadLen == 126)
                    {
                        //next 2 bytes represent length (big-endian)
                        byte[] lenBytes = new byte[2];
                        if(!ReadExact(stream, lenBytes, 2))
                        {
                            Console.WriteLine("Failed to read extended payload length.");
                            break; // Connection closed
                        }
                        // convert 2 bytes to ushort
                        if(BitConverter.IsLittleEndian) Array.Reverse(lenBytes);
                        payloadLen = BitConverter.ToUInt32(lenBytes, 0);
                    }
                    else if (payloadLen == 127)
                    {
                        byte[] lenBytes = new byte[8];
                        if(!ReadExact(stream, lenBytes, 8))
                        {
                            Console.WriteLine("Failed to read extended payload length.");
                            break; // Connection closed
                        }
                        payloadLen = BitConverter.ToUInt64(lenBytes, 0);
                    }

                    // read masking key if present (should always be for client to server messages)
                    byte[] maskingKey = null;
                    if (mask)
                    {
                        maskingKey = new byte[4];
                        if (!ReadExact(stream, maskingKey, 4))
                        {
                            Console.WriteLine("Failed to read masking key.");
                            break; // Connection closed
                        }
                    }

                    byte[] payload = new byte[payloadLen];
                    if (payloadLen > 0)
                    {
                        if(!ReadExact(stream, payload, (int)payloadLen))
                        {
                            Console.WriteLine("Failed to read payload data.");
                            break; // Connection closed
                        }
                        // Unmask the payload if masking key is present
                        if (mask && maskingKey != null)
                        {
                            for (int i = 0; i < payload.Length; i++)
                            {
                                payload[i] ^= maskingKey[i % 4]; // XOR with masking key
                            }
                        }
                    }

                    if (opcode == 0x1)
                    {
                        // Text frame
                        string message = Encoding.UTF8.GetString(payload);
                        Console.WriteLine($"Received message: \"{message}\"");
                        BroadcastMessage(message, client);
                    }
                    else if (opcode == 0x2)
                    {
                        Console.WriteLine($"Received binary message of {payloadLen} bytes (not expected currently).");
                    }
                }
            } 
            catch (Exception ex)
            {
                Console.WriteLine("Error in receive loop:" + ex.Message);
            }
            finally
            {
                lock (clientsLock)
                {
                    clients.Remove(client);
                }
                try
                {
                    client.Close();
                }
                catch
                {

                }
            }
        }

        static void BroadcastMessage(string message, TcpClient sender)
        {
            byte[] payload = Encoding.UTF8.GetBytes(message);
            // Build a WebSocket text frame to send to clients
            // 1. First byteL FIN=1 (0x80) and opcode = 0x1 (text)
            byte b0 = 0x80 | 0x1; // 1000 0001
            // 2. Determine payload length encoding
            byte b1;
            byte[] lengthBytes = null;
            ulong len = (ulong)payload.Length;
            if (len < 125)
            {
                b1 = (byte)len; // mask bit = 0 for server-to-client, length directly
            }
            else if (len <= 0xFFFF)
            {
                b1 = 126;
                lengthBytes = BitConverter.GetBytes((ushort)len);
                if (BitConverter.IsLittleEndian) Array.Reverse(lengthBytes);
            }
            else
            {
                b1 = 127;
                lengthBytes = BitConverter.GetBytes(len);
                if (BitConverter.IsLittleEndian) Array.Reverse(lengthBytes);
            }

            // Assemble frame bytes
            // (Note: server frames are not masked, so mask bit = 0 in b1 and no mask key after length)
            List<byte> frame = new List<byte> { b0, b1 };
            if (lengthBytes != null)
            {
                frame.AddRange(lengthBytes);
            }
            frame.AddRange(payload); // Add the payload data
            byte[] frameBytes = frame.ToArray();

            lock (clientsLock)
            {
                foreach( var client in clients)
                {
                    if (client == sender) continue; // send to others only
                    try
                    {
                        NetworkStream clientStream = client.GetStream();
                        clientStream.Write(frameBytes, 0, frameBytes.Length);
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine("Failed to send to a client : " + ex.Message);
                    }
                }
            }
            Console.WriteLine($"Broadcasted message: \"{message}\" to other clients" );
        }

        // Helper: read exactly "count" bytes from stream into buffer
        static bool ReadExact(NetworkStream stream, byte[] buffer, int count)
        {
            int offset = 0;
            while (offset < count)
            {
                int bytesRead = stream.Read(buffer, offset, count - offset);
                if (bytesRead == 0)
                {
                    return false; // Connection closed
                }
                offset += bytesRead;
            }

            return true; // Successfully read "count" bytes
        }

        static string GetTestPageHtml()
        {
            // Basic HTML/JS to test the chat
            return @"<!DOCTYPE html>
            <html lang=""en"">
            <head>
              <meta charset=""UTF-8"" />
              <title>WebSocket Test</title>
            </head>
            <body>
              <h2>WebSocket Chat Test</h2>
              <div>
                <textarea id=""messages"" cols=""60"" rows=""10"" readonly></textarea><br/>
                <input type=""text"" id=""messageInput"" placeholder=""Type a message..."" />
                <button onclick=""sendMessage()"">Send</button>
              </div>
              <script>
                let ws = new WebSocket(`ws://${location.host}/chat`);
                const messagesBox = document.getElementById('messages');
                ws.onopen = () => {
                  messagesBox.value += '*** WebSocket connected ***\\n';
                };
                ws.onmessage = (event) => {
                  messagesBox.value += 'Received: ' + event.data + '\\n';
                };
                ws.onclose = () => {
                  messagesBox.value += '*** WebSocket closed ***\\n';
                };
                function sendMessage() {
                  const input = document.getElementById('messageInput');
                  const msg = input.value;
                  if(msg) {
                    ws.send(msg);
                    messagesBox.value += 'Sent: ' + msg + '\\n';
                    input.value = '';
                  }
                }
              </script>
            </body>
            </html>";
        }


        static string ReadHttpRequest(NetworkStream stream)
        {
            // Read data until "\r\n\r\n" is found
            StringBuilder sb = new StringBuilder();
            byte[] buffer = new byte[1024];
            int bytesRead;
            while((bytesRead = stream.Read(buffer, 0, buffer.Length)) > 0)
            {
                string part = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                sb.Append(part);
                if (sb.ToString().Contains("\r\n\r\n"))
                    break;
            }
            if (sb.Length == 0)
            {
                return null; // No data read
            }
            return sb.ToString();
        }
    }
}
