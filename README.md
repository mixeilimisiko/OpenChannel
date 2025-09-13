# OpenChannel


**OpenChannel** is a hands-on learning repo that builds the *same* real-time chat/notification scenario at **three abstraction levels**:

1. **Layer 1 — Raw TCP**: Manual WebSocket handshake + frame parsing using `TcpListener`.
2. **Layer 2 — .NET WebSockets API**: Minimal API + `System.Net.WebSockets`.
3. **Layer 3 — SignalR**: Minimal API + SignalR hub with auto-reconnect & broadcasting.
