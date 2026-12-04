using System.Collections.Concurrent;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

internal static class Program
{
    const int UdpPort = 5001, TcpPort = 5000;
    static readonly Encoding Utf8 = new UTF8Encoding(false);

    static async Task Main(string[] args)
    {
        if (args.Length == 0) { Usage(); return; }
        switch (args[0].ToLowerInvariant())
        {
            case "discover-server" when args.Length >= 2: await DiscoverServer(args[1]); break;
            case "discover-client": await DiscoverClient(); break;
            case "presence-server": await PresenceServer(); break;
            case "presence-client" when args.Length >= 3: await PresenceClient(args[1], args[2]); break;
            case "flood-receiver": await FloodReceiver(args.Length > 1 && int.TryParse(args[1], out int b) ? b : 4 * 1024 * 1024, args.Length > 2 && int.TryParse(args[2], out int expected) ? expected : null); break;
            case "flood-sender" when args.Length >= 3: await FloodSender(args[1], int.Parse(args[2]), args.Length > 3 && args[3] == "delay0"); break;
            case "integrated-server" when args.Length >= 2: await IntegratedServer(args[1]); break;
            case "chat-find": await ChatFind(); break;
            case "reliable-server": await ReliableServer(); break;
            case "reliable-client" when args.Length >= 2: await ReliableClient(args[1]); break;
            default: Usage(); break;
        }
    }

    static void Usage()
    {
        Console.WriteLine("Задания 1–3 UDP:");
        Console.WriteLine("discover-server <имя> | discover-client");
        Console.WriteLine("presence-server | presence-client <host> <имя>");
        Console.WriteLine("flood-receiver [размер_буфера] [ожидаемое_количество] | flood-sender <host> <количество> [delay0]");
        Console.WriteLine("integrated-server <имя> | chat-find");
        Console.WriteLine("reliable-server | reliable-client <host>");
    }

    static IPAddress Resolve(string host) => IPAddress.TryParse(host, out var ip) ? ip : Dns.GetHostAddresses(host).First(x => x.AddressFamily == AddressFamily.InterNetwork);

    //1
    static async Task DiscoverServer(string name)
    {
        using var udp = new UdpClient(UdpPort);
        Console.WriteLine($"Discovery-сервер «{name}» слушает UDP {UdpPort}.");
        while (true)
        {
            var p = await udp.ReceiveAsync();
            if (Utf8.GetString(p.Buffer) != "DISCOVER") continue;
            await udp.SendAsync(Utf8.GetBytes($"HERE|{name}|{TcpPort}"), p.RemoteEndPoint);
            Console.WriteLine($"Ответ отправлен {p.RemoteEndPoint}");
        }
    }

    static async Task<List<(string Name, IPEndPoint EndPoint)>> FindServers()
    {
        using var udp = new UdpClient(0) { EnableBroadcast = true };
        await udp.SendAsync(Utf8.GetBytes("DISCOVER"), new IPEndPoint(IPAddress.Broadcast, UdpPort));
        Console.WriteLine("Ищем серверы 2 секунды...");
        var found = new Dictionary<string, (string, IPEndPoint)>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try
        {
            while (true)
            {
                var p = await udp.ReceiveAsync(cts.Token);
                var parts = Utf8.GetString(p.Buffer).Split('|');
                if (parts.Length != 3 || parts[0] != "HERE" || !int.TryParse(parts[2], out int port) || port is < 1 or > 65535) continue;
                var ep = new IPEndPoint(p.RemoteEndPoint.Address, port);
                found[$"{ep.Address}:{ep.Port}"] = (parts[1], ep);
            }
        }
        catch (OperationCanceledException) { }
        return found.Values.Select(x => (x.Item1, x.Item2)).ToList();
    }

    static async Task DiscoverClient()
    {
        var found = await FindServers();
        if (found.Count == 0) { Console.WriteLine("Серверы не найдены."); return; }
        Console.WriteLine("Найденные серверы:");
        for (int i = 0; i < found.Count; i++) Console.WriteLine($"{i + 1}. {found[i].Name} — {found[i].EndPoint}");
    }

    //2
    static async Task PresenceServer()
    {
        using var udp = new UdpClient(UdpPort);
        var online = new ConcurrentDictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        Console.WriteLine($"Presence-сервер слушает UDP {UdpPort}; таймаут 6 секунд.");
        var receive = Task.Run(async () =>
        {
            while (true)
            {
                var p = await udp.ReceiveAsync(); var a = Utf8.GetString(p.Buffer).Split('|', 2);
                if (a.Length != 2 || string.IsNullOrWhiteSpace(a[1])) continue;
                string name = a[1].Trim();
                if (a[0] == "ALIVE") { bool added = online.TryAdd(name, DateTime.UtcNow); online[name] = DateTime.UtcNow; if (added) Console.WriteLine($"[+] {name} в сети"); PrintOnline(online); }
                else if (a[0] == "BYE" && online.TryRemove(name, out _)) { Console.WriteLine($"[-] {name} вышел"); PrintOnline(online); }
            }
        });
        while (await timer.WaitForNextTickAsync())
            foreach (var u in online)
                if (DateTime.UtcNow - u.Value > TimeSpan.FromSeconds(6) && online.TryRemove(u.Key, out _)) { Console.WriteLine($"[-] {u.Key} ушёл по таймауту"); PrintOnline(online); }
        await receive;
    }

    static void PrintOnline(ConcurrentDictionary<string, DateTime> online) => Console.WriteLine("Сейчас онлайн: " + (online.IsEmpty ? "(никого)" : string.Join(", ", online.Keys.OrderBy(x => x))));

    static async Task PresenceClient(string host, string name)
    {
        var ep = new IPEndPoint(Resolve(host), UdpPort); using var udp = new UdpClient();
        Console.WriteLine($"Пользователь {name}, сервер {ep}. Enter — выход."); Task<string?> input = Task.Run(Console.ReadLine);
        while (!input.IsCompleted) { await udp.SendAsync(Utf8.GetBytes($"ALIVE|{name}"), ep); if (await Task.WhenAny(input, Task.Delay(2000)) == input) break; }
        await udp.SendAsync(Utf8.GetBytes($"BYE|{name}"), ep); Console.WriteLine("BYE отправлен.");
    }

    //3.1
    static async Task FloodReceiver(int bufferSize, int? expectedCount)
    {
        using var udp = new UdpClient(UdpPort); udp.Client.ReceiveBufferSize = bufferSize;
        Console.WriteLine($"Flood receiver: UDP {UdpPort}, ReceiveBufferSize={udp.Client.ReceiveBufferSize}. Ждём датаграммы...");
        var received = new HashSet<int>(); int? expected = expectedCount;
        while (true)
        {
            UdpReceiveResult p;
            try { p = await udp.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(3)); }
            catch (TimeoutException) { if (expected.HasValue || received.Count > 0) break; else continue; }
            if (p.Buffer.Length < 4) continue;
            int seq = BinaryPrimitives.ReadInt32BigEndian(p.Buffer.AsSpan(0, 4));
            if (seq == int.MinValue && p.Buffer.Length >= 8) { expected = BinaryPrimitives.ReadInt32BigEndian(p.Buffer.AsSpan(4, 4)); continue; }
            if (seq >= 0) received.Add(seq);
        }
        int total = expected ?? received.Count; int lost = Math.Max(0, total - received.Count);
        Console.WriteLine($"Получено уникальных: {received.Count} из {total}; потеряно: {lost}; потери: {(total == 0 ? 0 : lost * 100.0 / total):F2}%");
    }

    static async Task FloodSender(string host, int count, bool delay0)
    {
        using var udp = new UdpClient(); var ep = new IPEndPoint(Resolve(host), UdpPort); byte[] packet = new byte[4];
        Console.WriteLine($"Отправляем {count:N0} датаграмм на {ep}; Task.Delay(0): {(delay0 ? "да" : "нет")}");
        for (int i = 0; i < count; i++) { BinaryPrimitives.WriteInt32BigEndian(packet, i); await udp.SendAsync(packet, ep); if (delay0) await Task.Delay(0); }
        byte[] end = new byte[8]; BinaryPrimitives.WriteInt32BigEndian(end.AsSpan(0, 4), int.MinValue); BinaryPrimitives.WriteInt32BigEndian(end.AsSpan(4, 4), count); await udp.SendAsync(end, ep);
        Console.WriteLine("Отправка завершена.");
    }

    //3.2
    static async Task IntegratedServer(string name)
    {
        using var udp = new UdpClient(UdpPort); var listener = new TcpListener(IPAddress.Any, TcpPort); listener.Start();
        var clients = new ConcurrentDictionary<TcpClient, string>();
        Console.WriteLine($"Объединённый сервер «{name}»: UDP {UdpPort} (поиск), TCP {TcpPort} (чат).");
        _ = Task.Run(async () => { while (true) { var p = await udp.ReceiveAsync(); if (Utf8.GetString(p.Buffer) == "DISCOVER") await udp.SendAsync(Utf8.GetBytes($"HERE|{name}|{TcpPort}"), p.RemoteEndPoint); } });
        while (true) { var client = await listener.AcceptTcpClientAsync(); _ = HandleChatClient(client, clients); }
    }

    static async Task HandleChatClient(TcpClient client, ConcurrentDictionary<TcpClient, string> clients)
    {
        string name = "Гость"; try
        {
            using (client) using (var reader = new StreamReader(client.GetStream(), Utf8, false, 1024, true)) using (var writer = new StreamWriter(client.GetStream(), Utf8, 1024, true) { AutoFlush = true })
            {
                name = (await reader.ReadLineAsync())?.Trim() ?? "Гость"; if (name.Length == 0) name = "Гость"; clients[client] = name;
                await Broadcast(clients, $"*** {name} подключился ***"); string? line;
                while ((line = await reader.ReadLineAsync()) != null) { if (line.Equals("/exit", StringComparison.OrdinalIgnoreCase)) break; await Broadcast(clients, $"{name}: {line}"); }
            }
        }
        catch (IOException) { }
        finally { clients.TryRemove(client, out _); await Broadcast(clients, $"*** {name} отключился ***"); }
    }

    static async Task Broadcast(ConcurrentDictionary<TcpClient, string> clients, string message)
    {
        byte[] data = Utf8.GetBytes(message + "\n");
        foreach (var c in clients.Keys) try { await c.GetStream().WriteAsync(data); } catch { }
        Console.WriteLine(message);
    }

    static async Task ChatFind()
    {
        var found = await FindServers();

        if (found.Count == 0)
        {
            Console.WriteLine("Серверы не найдены. Проверьте, что integrated-server запущен.");
            return;
        }

        for (int i = 0; i < found.Count; i++)
        {
            Console.WriteLine($"{i + 1}. {found[i].Name} — {found[i].EndPoint}");
        }

        Console.Write("Выберите сервер (номер): ");
        if (!int.TryParse(Console.ReadLine(), out int number) ||
            number < 1 || number > found.Count)
        {
            Console.WriteLine("Неверный номер.");
            return;
        }

        Console.Write("Ваше имя: ");
        string name = Console.ReadLine()?.Trim() ?? "Гость";

        if (name.Length == 0)
        {
            name = "Гость";
        }

        var server = found[number - 1].EndPoint;
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(server.Address, server.Port);

        using var reader = new StreamReader(tcp.GetStream(), Utf8);
        using var writer = new StreamWriter(tcp.GetStream(), Utf8)
        {
            AutoFlush = true
        };

        await writer.WriteLineAsync(name);
        Console.WriteLine("Подключено. Пишите сообщения; /exit — выход.");

        var receive = Task.Run(async () =>
        {
            try
            {
                string? message;
                while ((message = await reader.ReadLineAsync()) != null)
                {
                    Console.WriteLine(message);
                }
            }
            catch
            {

            }
        });

        while (true)
        {
            string? line = Console.ReadLine();

            if (line == null || line.Equals("/exit", StringComparison.OrdinalIgnoreCase))
            {
                await writer.WriteLineAsync("/exit");
                break;
            }

            await writer.WriteLineAsync(line);
        }

        try
        {
            await receive.WaitAsync(TimeSpan.FromSeconds(1));
        }
        catch
        {

        }
    }

    //3.3
    static async Task ReliableServer()
    {
        using var udp = new UdpClient(UdpPort); Console.WriteLine($"Reliable UDP-сервер слушает порт {UdpPort}.");
        while (true)
        {
            var p = await udp.ReceiveAsync(); string msg = Utf8.GetString(p.Buffer); var a = msg.Split('|', 3);
            if (a.Length != 3 || a[0] != "MSG" || !int.TryParse(a[1], out int seq)) continue;
            Console.WriteLine($"Получено #{seq}: {a[2]}"); await udp.SendAsync(Utf8.GetBytes($"ACK|{seq}"), p.RemoteEndPoint);
        }
    }

    static async Task ReliableClient(string host)
    {
        using var udp = new UdpClient(0); udp.Client.ReceiveTimeout = 1000; var ep = new IPEndPoint(Resolve(host), UdpPort); int seq = 0;
        Console.WriteLine($"Надёжная отправка на {ep}. Введите сообщение; пустая строка — выход.");
        while (true)
        {
            Console.Write("> "); string? message = Console.ReadLine(); if (string.IsNullOrEmpty(message)) return; seq++;
            byte[] data = Utf8.GetBytes($"MSG|{seq}|{message}"); bool acked = false;
            for (int attempt = 1; attempt <= 5 && !acked; attempt++)
            {
                await udp.SendAsync(data, ep); Console.WriteLine($"Отправка #{seq}, попытка {attempt}/5");
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                try { var reply = await udp.ReceiveAsync(cts.Token); acked = Utf8.GetString(reply.Buffer) == $"ACK|{seq}"; }
                catch (OperationCanceledException) { }
            }
            Console.WriteLine(acked ? $"ACK получен для #{seq}. Доставка подтверждена." : $"Не удалось доставить #{seq} после 5 попыток.");
        }
    }
}
