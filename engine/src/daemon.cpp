// daemon.cpp — `carded`, the storage engine daemon.
//
// Listens on a Unix domain socket, accepts framed binary requests (see
// protocol.h), and dispatches them to a shared Engine. One thread per
// connection; the Engine is internally synchronized.
//
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <csignal>
#include <ctime>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "carde/engine.h"
#include "carde/protocol.h"
#include "carde/shmring.h"

namespace {
using namespace carde;

std::atomic<bool> g_stop{false};
int g_listen_fd = -1;
std::string g_sock_path;

void onSignal(int) { g_stop = true; if (g_listen_fd >= 0) ::shutdown(g_listen_fd, SHUT_RDWR); }

bool readN(int fd, uint8_t* buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = ::read(fd, buf + got, n - got);
    if (r <= 0) return false;
    got += static_cast<size_t>(r);
  }
  return true;
}
bool writeN(int fd, const uint8_t* buf, size_t n) {
  size_t off = 0;
  while (off < n) {
    ssize_t w = ::write(fd, buf + off, n - off);
    if (w < 0) return false;
    off += static_cast<size_t>(w);
  }
  return true;
}

template <typename T>
void put(std::vector<uint8_t>& v, T x) {
  const uint8_t* p = reinterpret_cast<const uint8_t*>(&x);
  v.insert(v.end(), p, p + sizeof(T));
}
template <typename T>
T get(const uint8_t* p) {
  T x;
  std::memcpy(&x, p, sizeof(T));
  return x;
}

bool sendFrame(int fd, const std::vector<uint8_t>& payload) {
  uint32_t len = static_cast<uint32_t>(payload.size());
  if (!writeN(fd, reinterpret_cast<uint8_t*>(&len), 4)) return false;
  return writeN(fd, payload.data(), payload.size());
}

void handle(int fd, Engine* eng) {
  for (;;) {
    uint8_t lenbuf[4];
    if (!readN(fd, lenbuf, 4)) break;
    uint32_t len = get<uint32_t>(lenbuf);
    if (len == 0 || len > proto::kMaxFrame) break;
    std::vector<uint8_t> req(len);
    if (!readN(fd, req.data(), len)) break;

    const uint8_t* p = req.data();
    uint8_t op = *p++;
    std::vector<uint8_t> resp;

    switch (op) {
      case proto::kPing:
        resp.push_back(proto::kOk);
        break;
      case proto::kWrite: {
        uint32_t count = get<uint32_t>(p); p += 4;
        const size_t recsz = 8 + 8 + 8;
        if (req.size() < 1 + 4 + static_cast<size_t>(count) * recsz) {
          resp.push_back(proto::kBadRequest);
          break;
        }
        uint64_t accepted = 0;
        for (uint32_t i = 0; i < count; ++i) {
          uint64_t sid = get<uint64_t>(p); p += 8;
          int64_t ts = get<int64_t>(p); p += 8;
          double val = get<double>(p); p += 8;
          eng->append(sid, ts, val);
          ++accepted;
        }
        resp.push_back(proto::kOk);
        put(resp, accepted);
        break;
      }
      case proto::kQuery: {
        uint64_t sid = get<uint64_t>(p); p += 8;
        int64_t start = get<int64_t>(p); p += 8;
        int64_t end = get<int64_t>(p); p += 8;
        uint8_t agg = *p++;
        QueryResult qr = eng->query(sid, start, end, static_cast<Agg>(agg));
        resp.push_back(proto::kOk);
        if (static_cast<Agg>(agg) == Agg::Raw) {
          put(resp, static_cast<uint32_t>(qr.points.size()));
          for (auto& s : qr.points) { put(resp, s.ts_ms); put(resp, s.value); }
        } else {
          uint8_t has = qr.scalar.has_value() ? 1 : 0;
          resp.push_back(has);
          put(resp, has ? *qr.scalar : 0.0);
        }
        break;
      }
      case proto::kStats: {
        EngineStats st = eng->stats();
        resp.push_back(proto::kOk);
        put(resp, st.series); put(resp, st.samples);
        put(resp, st.chunks); put(resp, st.chunk_bytes);
        break;
      }
      default:
        resp.push_back(proto::kBadRequest);
    }
    if (!sendFrame(fd, resp)) break;
  }
  ::close(fd);
}

}  // namespace

int main(int argc, char** argv) {
  std::string sock = "/tmp/carde.sock";
  std::string wal = "/tmp/carde.wal";
  std::string shm_path;
  uint64_t shm_capacity = 1u << 20;  // 1M slots default
  bool no_wal = false;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--socket" && i + 1 < argc) sock = argv[++i];
    else if (a == "--wal" && i + 1 < argc) wal = argv[++i];
    else if (a == "--no-wal") no_wal = true;
    else if (a == "--shm" && i + 1 < argc) shm_path = argv[++i];
    else if (a == "--shm-capacity" && i + 1 < argc) shm_capacity = std::strtoull(argv[++i], nullptr, 10);
  }
  g_sock_path = sock;

  std::signal(SIGINT, onSignal);
  std::signal(SIGTERM, onSignal);
  std::signal(SIGPIPE, SIG_IGN);

  Engine engine(no_wal ? "" : wal);
  size_t recovered = engine.recover();
  std::cerr << "carded: recovered " << recovered << " samples from WAL\n";

  // Optional ingest fast path: a single consumer thread draining the
  // shared-memory ring (the Go control plane is the producer).
  std::unique_ptr<carde::shm::ShmRing> ring;
  std::thread shm_thread;
  if (!shm_path.empty()) {
    ring.reset(carde::shm::ShmRing::create(shm_path, shm_capacity));
    if (!ring) { std::perror("shm create"); return 1; }
    std::cerr << "carded: shm ingest ring at " << shm_path
              << " (" << ring->capacity() << " slots)\n";
    shm_thread = std::thread([&] {
      int idle = 0;
      while (!g_stop) {
        size_t n = ring->poll([&](const carde::shm::Record& r) {
          engine.append(r.series_id, r.ts_ms, r.value);
        }, 8192);
        if (n == 0) {
          // Back off when idle so we don't monopolize the CPU (matters on
          // small boxes); ramp from spin -> yield -> short sleep.
          if (++idle < 64) { /* spin */ }
          else if (idle < 1024) std::this_thread::yield();
          else { struct timespec ts{0, 50000}; nanosleep(&ts, nullptr); }
        } else {
          idle = 0;
        }
      }
    });
  }

  ::unlink(sock.c_str());
  g_listen_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (g_listen_fd < 0) { std::perror("socket"); return 1; }
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, sock.c_str(), sizeof(addr.sun_path) - 1);
  if (::bind(g_listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    std::perror("bind"); return 1;
  }
  if (::listen(g_listen_fd, 128) < 0) { std::perror("listen"); return 1; }
  std::cerr << "carded: listening on " << sock << "\n";

  std::vector<std::thread> conns;
  while (!g_stop) {
    int fd = ::accept(g_listen_fd, nullptr, nullptr);
    if (fd < 0) { if (g_stop) break; continue; }
    conns.emplace_back(handle, fd, &engine);
    conns.back().detach();
  }
  ::close(g_listen_fd);
  ::unlink(sock.c_str());
  if (shm_thread.joinable()) shm_thread.join();
  std::cerr << "carded: shut down\n";
  return 0;
}
