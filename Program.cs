// Мінімальний signaling-сервер: лише передає службові повідомлення (SDP/ICE)
// між двома учасниками однієї кімнати. Чат-трафік через нього НЕ проходить.
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;

var builder = WebApplication.CreateBuilder(args);
var port = Environment.GetEnvironmentVariable("PORT");
if (port != null) builder.WebHost.UseUrls($"http://0.0.0.0:{port}");
var app = builder.Build();
app.UseWebSockets();

var rooms = new ConcurrentDictionary<string, List<WebSocket>>();

static Task Send(WebSocket ws, string text) =>
    ws.State == WebSocketState.Open
        ? ws.SendAsync(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, true, CancellationToken.None)
        : Task.CompletedTask;

app.MapGet("/", () => "p2p signaling ok");

app.Map("/ws/{room}", async (HttpContext ctx, string room) =>
{
    if (!ctx.WebSockets.IsWebSocketRequest) { ctx.Response.StatusCode = 400; return; }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();

    var list = rooms.GetOrAdd(room, _ => new List<WebSocket>());
    WebSocket? first = null;
    bool full = false;
    lock (list)
    {
        if (list.Count >= 2) full = true;
        else { list.Add(ws); if (list.Count == 2) first = list[0]; }
    }
    if (full) { await Send(ws, "{\"t\":\"full\"}"); return; }
    // Другий учасник приєднався -> перший створює offer
    if (first != null) await Send(first, "{\"t\":\"peer-joined\"}");

    var buf = new byte[16 * 1024];
    try
    {
        while (ws.State == WebSocketState.Open)
        {
            using var ms = new MemoryStream();
            WebSocketReceiveResult r;
            do
            {
                r = await ws.ReceiveAsync(buf, CancellationToken.None);
                if (r.MessageType == WebSocketMessageType.Close) goto done;
                ms.Write(buf, 0, r.Count);
            } while (!r.EndOfMessage);

            WebSocket? peer;
            lock (list) peer = list.FirstOrDefault(w => w != ws);
            if (peer != null) await Send(peer, Encoding.UTF8.GetString(ms.ToArray()));
        }
    }
    catch (WebSocketException) { }
    done:
    WebSocket? left;
    lock (list)
    {
        list.Remove(ws);
        left = list.FirstOrDefault();
        if (list.Count == 0) rooms.TryRemove(room, out _);
    }
    if (left != null) await Send(left, "{\"t\":\"peer-left\"}");
});

app.Run();
