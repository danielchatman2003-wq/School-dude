"""Find which AWS zone is closest to Kalshi. Run on each test server:
    python3 deploy/kalshi_zone_test.py
Prints this server's zone, then TCP connect time to every Kalshi IP (Kalshi's
load balancer has one IP per zone; the IP in YOUR zone answers fastest), then
full HTTPS request times. Run it in all 3 Ohio zones and keep the fastest."""
import socket, ssl, statistics, time, urllib.request

HOSTS = ["external-api.kalshi.com", "external-api-ws.kalshi.com"]

def zone():
    try:
        tok = urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/api/token", method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}), timeout=1).read().decode()
        g = lambda p: urllib.request.urlopen(urllib.request.Request(
            "http://169.254.169.254/latest/meta-data/" + p,
            headers={"X-aws-ec2-metadata-token": tok}), timeout=1).read().decode()
        return f"{g('placement/availability-zone')} (zone id {g('placement/availability-zone-id')})"
    except Exception:
        return "not on EC2"

def tcp_ms(ip, n=20):
    out = []
    for _ in range(n):
        t = time.perf_counter()
        s = socket.create_connection((ip, 443), timeout=3)
        out.append((time.perf_counter() - t) * 1000)
        s.close()
    return statistics.median(out), min(out)

def https_ms(host, n=20):
    ctx = ssl.create_default_context()
    s = ctx.wrap_socket(socket.create_connection((host, 443)), server_hostname=host)
    req = (f"GET /trade-api/v2/exchange/status HTTP/1.1\r\nHost: {host}\r\n"
           "Connection: keep-alive\r\n\r\n").encode()
    out = []
    for _ in range(n):
        t = time.perf_counter()
        s.sendall(req)
        buf = b""
        while b"\r\n\r\n" not in buf:
            buf += s.recv(65536)
        head, _, body = buf.partition(b"\r\n\r\n")
        ln = int([l.split(b":")[1] for l in head.split(b"\r\n") if l.lower().startswith(b"content-length")][0])
        while len(body) < ln:
            body += s.recv(65536)
        out.append((time.perf_counter() - t) * 1000)
    s.close()
    return statistics.median(out), min(out)

print("this server:", zone())
for h in HOSTS:
    ips = sorted({a[4][0] for a in socket.getaddrinfo(h, 443, socket.AF_INET)})
    print(f"\n{h}")
    for ip in ips:
        med, mn = tcp_ms(ip)
        print(f"  TCP connect {ip:<16} median {med:6.2f} ms   best {mn:6.2f} ms")
    med, mn = https_ms(h)
    print(f"  HTTPS request (warm)     median {med:6.2f} ms   best {mn:6.2f} ms")
