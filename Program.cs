using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

var builder = WebApplication.CreateBuilder(args);
var port = Environment.GetEnvironmentVariable("PORT") ?? "10000";
builder.WebHost.UseUrls($"http://0.0.0.0:{port}");
var app = builder.Build();
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(20) });
app.MapGet("/", () => "BallRicoshet server is running");
app.MapGet("/health", () => Results.Ok(new { ok = true, waiting = Lobby.WaitingCount }));
app.MapGet("/version", () => Results.Ok(new {
    version = Environment.GetEnvironmentVariable("GAME_VERSION") ?? "0.0.3.2",
    tg = Environment.GetEnvironmentVariable("TG_URL") ?? "https://t.me/foplikfomk",
    itch = Environment.GetEnvironmentVariable("ITCH_URL") ?? "https://foplikfomk.itch.io/ballricoshet",
}));
app.Map("/ws", async (HttpContext ctx) => {
    if (!ctx.WebSockets.IsWebSocketRequest) { ctx.Response.StatusCode = 400; return; }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
    await GameServer.HandleAsync(ws);
});
app.Run();

sealed class Player
{
    public readonly string Id = Guid.NewGuid().ToString("N")[..8];
    public readonly WebSocket Socket;
    public volatile Room? Room;
    public bool Ready;
    public string AuthUid = "";
    public string FighterId = "pruzek";
    public string Nick = "Игрок";
    public string PassiveId = "passive1", AbilityId = "ability1", GadgetId = "gadget1";
    public float MaxHp = 8000f, Hp = 8000f;
    public bool IsDemon;
    public int Kills;
    public DateTime DmgWindow = DateTime.UtcNow;
    public float DmgSum;
    public DateTime LastHeal = DateTime.UtcNow;
    public DateTime StateWindow = DateTime.UtcNow;
    public int StateMessages;
    public DateTime HitWindow = DateTime.UtcNow;
    public int HitMessages;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    public Player(WebSocket socket) => Socket = socket;
    public async Task SendAsync(string msg)
    {
        if (Socket.State != WebSocketState.Open) return;
        await _sendLock.WaitAsync();
        try {
            var bytes = Encoding.UTF8.GetBytes(msg);
            await Socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, CancellationToken.None);
        } catch { } finally { _sendLock.Release(); }
    }
}

sealed class Room
{
    public readonly object Gate = new();
    public readonly Player A, B;
    public bool Started, Over;
    public Room(Player a, Player b) { A = a; B = b; }
    public Player Other(Player p) => p == A ? B : A;
}

static class Lobby
{
    private static readonly object Gate = new();
    private static Player? _waiting;
    public static int WaitingCount { get { lock (Gate) return _waiting != null ? 1 : 0; } }
    public static async Task EnqueueAsync(Player p)
    {
        if (p.Socket.State != WebSocketState.Open) return;
        Player? partner = null;
        lock (Gate) {
            if (_waiting != null && _waiting != p && _waiting.Socket.State == WebSocketState.Open) { partner = _waiting; _waiting = null; }
            else _waiting = p;
        }
        if (partner == null) return;
        var room = new Room(partner, p);
        partner.Room = room; p.Room = room;
        partner.Ready = false; p.Ready = false;
        await partner.SendAsync($"MATCH_FOUND:{p.Id}:0");
        await p.SendAsync($"MATCH_FOUND:{partner.Id}:1");
        _ = StartTimeoutAsync(room);
    }
    private static async Task StartTimeoutAsync(Room room)
    {
        await Task.Delay(TimeSpan.FromSeconds(15));
        bool pending;
        lock (room.Gate) pending = !room.Started && !room.Over;
        if (!pending) return;
        foreach (var pl in new[] { room.A, room.B }) if (!pl.Ready) try { pl.Socket.Abort(); } catch { }
    }
    public static async Task DisconnectAsync(Player p)
    {
        lock (Gate) if (_waiting == p) _waiting = null;
        var room = p.Room;
        if (room == null) return;
        p.Room = null;
        Player other;
        bool wasStarted, wasOver;
        lock (room.Gate) { other = room.Other(p); wasOver = room.Over; wasStarted = room.Started; room.Over = true; }
        if (wasOver) return;
        other.Room = null;
        if (wasStarted) await other.SendAsync("OPP_LEFT");
        else { other.Ready = false; await other.SendAsync("REQUEUE"); await EnqueueAsync(other); }
    }
}

static class GameServer
{
    private const float MatchSeconds = 600f;
    private const float MaxDamagePerSecond = 20000f;
    private const float RespawnSeconds = 3f;
    private const float MaxHitDamage = 10000f;
    private const float HealPerSecCap = 10000f;
    private const int MaxStateMessagesPerSecond = 45;
    private const int MaxHitMessagesPerSecond = 30;
    private static readonly HttpClient FirebaseHttp = new() { Timeout = TimeSpan.FromSeconds(8) };
    private static readonly HashSet<string> FreeFighters = new(StringComparer.Ordinal) { "pruzek", "brooks", "reiko", "veyla" };
    private static readonly Dictionary<string, float> FighterHp = new(StringComparer.Ordinal) {
        ["pruzek"] = 8000f, ["brooks"] = 10500f, ["reiko"] = 7500f, ["veyla"] = 6500f, ["belial"] = 7200f
    };
    private static string SafeId(string[] parts, int idx, string def)
        => parts.Length > idx && Regex.IsMatch(parts[idx], "^[a-z0-9_]{1,24}$") ? parts[idx] : def;

    public static async Task HandleAsync(WebSocket ws)
    {
        var p = new Player(ws);
        var buf = new byte[4096];
        var ms = new MemoryStream();
        try {
            await p.SendAsync($"HELLO:{p.Id}");
            await Lobby.EnqueueAsync(p);
            while (ws.State == WebSocketState.Open) {
                var msg = await ReceiveTextAsync(ws, buf, ms);
                if (msg == null) break;
                await DispatchAsync(p, msg);
            }
        } catch { }
        finally { await Lobby.DisconnectAsync(p); try { ws.Abort(); } catch { } }
    }

    private static async Task<string?> ReceiveTextAsync(WebSocket ws, byte[] buf, MemoryStream ms)
    {
        ms.SetLength(0);
        WebSocketReceiveResult r;
        do {
            r = await ws.ReceiveAsync(new ArraySegment<byte>(buf), CancellationToken.None);
            if (r.MessageType == WebSocketMessageType.Close) return null;
            if (r.MessageType != WebSocketMessageType.Text) return null;
            ms.Write(buf, 0, r.Count);
            if (ms.Length > 16 * 1024) return null;
        } while (!r.EndOfMessage);
        return Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
    }

    private static async Task DispatchAsync(Player p, string msg)
    {
        int i = msg.IndexOf(':');
        string cmd = i < 0 ? msg : msg[..i];
        string arg = i < 0 ? "" : msg[(i + 1)..];
        switch (cmd) {
            case "READY": await OnReadyAsync(p, arg); break;
            case "S": await OnStateAsync(p, arg); break;
            case "HIT": await OnHitAsync(p, arg); break;
            case "HURT": await OnHurtAsync(p, arg); break;
            case "PING": await p.SendAsync("PONG:" + arg); break;
            case "HEAL": await OnHealAsync(p, arg); break;
            case "LEAVE": p.Socket.Abort(); break;
        }
    }

    private static async Task<(string Uid, HashSet<string> Owned)?> LoadFirebaseProfileAsync(string idToken)
    {
        string apiKey = Environment.GetEnvironmentVariable("FIREBASE_API_KEY") ?? "";
        if (string.IsNullOrWhiteSpace(apiKey) || string.IsNullOrWhiteSpace(idToken)) return null;
        try {
            using var verifyResp = await FirebaseHttp.PostAsync(
                $"https://identitytoolkit.googleapis.com/v1/accounts:lookup?key={Uri.EscapeDataString(apiKey)}",
                new StringContent(JsonSerializer.Serialize(new { idToken }), Encoding.UTF8, "application/json"));
            if (!verifyResp.IsSuccessStatusCode) return null;
            using var verifyDoc = JsonDocument.Parse(await verifyResp.Content.ReadAsStringAsync());
            if (!verifyDoc.RootElement.TryGetProperty("users", out var users) || users.GetArrayLength() == 0) return null;
            string uid = users[0].GetProperty("localId").GetString() ?? "";
            if (uid.Length == 0) return null;

            using var req = new HttpRequestMessage(HttpMethod.Get,
                $"https://firestore.googleapis.com/v1/projects/ballricoshet/databases/(default)/documents/users/{Uri.EscapeDataString(uid)}/profile/main");
            req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", idToken);
            using var profileResp = await FirebaseHttp.SendAsync(req);
            if (!profileResp.IsSuccessStatusCode) return null;
            using var profileDoc = JsonDocument.Parse(await profileResp.Content.ReadAsStringAsync());
            var owned = new HashSet<string>(StringComparer.Ordinal);
            if (profileDoc.RootElement.TryGetProperty("fields", out var fields)
                && fields.TryGetProperty("ownedFighterIds", out var ownedField)
                && ownedField.TryGetProperty("arrayValue", out var array)
                && array.TryGetProperty("values", out var values)) {
                foreach (var v in values.EnumerateArray())
                    if (v.TryGetProperty("stringValue", out var value)) {
                        var id = value.GetString();
                        if (!string.IsNullOrWhiteSpace(id)) owned.Add(id);
                    }
            }
            return (uid, owned);
        } catch { return null; }
    }

    private static async Task OnReadyAsync(Player p, string arg)
    {
        var room = p.Room;
        if (room == null) return;
        var parts = arg.Split(':', 7);
        string fid = parts.Length > 0 ? parts[0] : "";
        if (!FighterHp.TryGetValue(fid, out float maxHp)) {
            await p.SendAsync("ERROR:UNKNOWN_FIGHTER"); p.Socket.Abort(); return;
        }
        string idToken = parts.Length > 6 ? parts[6] : "";
        var profile = await LoadFirebaseProfileAsync(idToken);
        if (profile == null) { await p.SendAsync("ERROR:AUTH_REQUIRED"); p.Socket.Abort(); return; }
        if (!FreeFighters.Contains(fid) && !profile.Value.Owned.Contains(fid)) {
            await p.SendAsync("ERROR:FIGHTER_LOCKED"); p.Socket.Abort(); return;
        }
        string nick = parts.Length > 2 ? new string(parts[2].Where(c => !char.IsControl(c) && c != ':').ToArray()).Trim() : "";
        if (nick.Length == 0) nick = "Игрок";
        if (nick.Length > 16) nick = nick[..16];
        string passive = SafeId(parts, 3, "passive1");
        string ability = SafeId(parts, 4, "ability1");
        string gadget = SafeId(parts, 5, "gadget1");
        bool start = false;
        lock (room.Gate) {
            if (room.Over || room.Started || p.Ready) return;
            p.AuthUid = profile.Value.Uid;
            p.FighterId = fid;
            p.Nick = nick;
            p.PassiveId = passive; p.AbilityId = ability; p.GadgetId = gadget;
            p.MaxHp = maxHp; p.Hp = maxHp; // never trust client-supplied maxHp
            p.Ready = true;
            if (room.A.Ready && room.B.Ready) { room.Started = true; start = true; }
        }
        if (start) {
            await room.A.SendAsync($"START:{room.B.FighterId}:{room.B.Nick}:{room.B.PassiveId}:{room.B.AbilityId}:{room.B.GadgetId}");
            await room.B.SendAsync($"START:{room.A.FighterId}:{room.A.Nick}:{room.A.PassiveId}:{room.A.AbilityId}:{room.A.GadgetId}");
            _ = MatchTimerAsync(room);
        }
    }

    private static bool AllowState(Player p)
    {
        var now = DateTime.UtcNow;
        if ((now - p.StateWindow).TotalSeconds >= 1) { p.StateWindow = now; p.StateMessages = 0; }
        return ++p.StateMessages <= MaxStateMessagesPerSecond;
    }
    private static bool AllowHitMessage(Player p)
    {
        var now = DateTime.UtcNow;
        if ((now - p.HitWindow).TotalSeconds >= 1) { p.HitWindow = now; p.HitMessages = 0; }
        return ++p.HitMessages <= MaxHitMessagesPerSecond;
    }

    private static async Task OnStateAsync(Player p, string payload)
    {
        var room = p.Room;
        if (room == null || payload.Length > 2048 || !(payload.StartsWith("I,") || payload.StartsWith("N;")) || !AllowState(p)) return;
        Player other;
        lock (room.Gate) { if (!room.Started || room.Over) return; other = room.Other(p); }
        await other.SendAsync("S:" + payload);
    }

    private static async Task OnHitAsync(Player shooter, string arg)
    {
        var room = shooter.Room;
        if (room == null || !AllowHitMessage(shooter)) return;
        await DamageAsync(room, room.Other(shooter), shooter, arg);
    }
    private static async Task OnHurtAsync(Player victim, string arg)
    {
        var room = victim.Room;
        if (room == null || !AllowHitMessage(victim)) return;
        await DamageAsync(room, victim, room.Other(victim), arg);
    }

    private static async Task DamageAsync(Room room, Player victim, Player shooter, string arg)
    {
        if (!float.TryParse(arg, NumberStyles.Float, CultureInfo.InvariantCulture, out var dmg)) return;
        dmg = Math.Clamp(dmg, 0f, MaxHitDamage);
        if (dmg <= 0f) return;
        bool killed = false, demonTransform = false;
        lock (room.Gate) {
            if (!room.Started || room.Over || victim.Hp <= 0f) return;
            var now = DateTime.UtcNow;
            if ((now - victim.DmgWindow).TotalSeconds >= 1.0) { victim.DmgWindow = now; victim.DmgSum = 0f; }
            if (victim.DmgSum + dmg > MaxDamagePerSecond) return;
            victim.DmgSum += dmg;
            victim.Hp = Math.Max(0f, victim.Hp - dmg);
            if (victim.Hp <= 0f) {
                killed = true;
                if (victim.FighterId == "belial" && !victim.IsDemon) {
                    victim.IsDemon = true;
                    victim.MaxHp = 8000f;
                    demonTransform = true; // first death is a transformation, not a kill
                } else shooter.Kills++;
            }
        }
        await SendHpAsync(room);
        if (killed) {
            if (!demonTransform) await SendKillsAsync(room);
            _ = RespawnAsync(room, victim, demonTransform);
        }
    }

    private static async Task OnHealAsync(Player p, string arg)
    {
        var room = p.Room;
        if (room == null) return;
        if (!float.TryParse(arg, NumberStyles.Float, CultureInfo.InvariantCulture, out var amount)) return;
        bool changed = false;
        var now = DateTime.UtcNow;
        lock (room.Gate) {
            double sec = Math.Min((now - p.LastHeal).TotalSeconds, 1.0);
            p.LastHeal = now;
            if (!room.Started || room.Over || p.Hp <= 0f) return;
            float allowed = (float)(sec * HealPerSecCap) + 60f;
            amount = Math.Clamp(amount, 0f, allowed);
            float before = p.Hp;
            p.Hp = Math.Min(p.MaxHp, p.Hp + amount);
            changed = p.Hp > before + 0.01f;
        }
        if (changed) await SendHpAsync(room);
    }

    private static async Task RespawnAsync(Room room, Player victim, bool demonTransform)
    {
        await Task.Delay(TimeSpan.FromSeconds(RespawnSeconds));
        lock (room.Gate) {
            if (room.Over) return;
            victim.Hp = victim.MaxHp;
        }
        await SendHpAsync(room);
        if (demonTransform) {
            await room.A.SendAsync($"DEMON:{victim.Id}");
            await room.B.SendAsync($"DEMON:{victim.Id}");
        }
    }

    private static async Task MatchTimerAsync(Room room)
    {
        await Task.Delay(TimeSpan.FromSeconds(MatchSeconds));
        Player? winner = null;
        lock (room.Gate) {
            if (room.Over) return;
            room.Over = true;
            if (room.A.Kills > room.B.Kills) winner = room.A;
            else if (room.B.Kills > room.A.Kills) winner = room.B;
        }
        if (winner == null) { await room.A.SendAsync("DRAW"); await room.B.SendAsync("DRAW"); }
        else { await winner.SendAsync("WIN"); await room.Other(winner).SendAsync("DEAD"); }
    }
    private static async Task SendKillsAsync(Room room)
    {
        int a, b;
        lock (room.Gate) { a = room.A.Kills; b = room.B.Kills; }
        await room.A.SendAsync($"KILLS:{a}:{b}");
        await room.B.SendAsync($"KILLS:{b}:{a}");
    }
    private static async Task SendHpAsync(Room room)
    {
        int a, b;
        lock (room.Gate) { a = (int)MathF.Ceiling(room.A.Hp); b = (int)MathF.Ceiling(room.B.Hp); }
        await room.A.SendAsync($"HP:{a}:{b}");
        await room.B.SendAsync($"HP:{b}:{a}");
    }
}
