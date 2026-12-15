// Лабораторная работа №3. P2P-мессенджер.
// Музыченко Владимир Александрович, НМТ-343901.
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
using Socket = SOCKET;
using AddrLen = int;
constexpr Socket Invalid = INVALID_SOCKET;
#else
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <cerrno>
#include <csignal>
using Socket = int;
using AddrLen = socklen_t;
constexpr Socket Invalid = -1;
#endif
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <deque>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <utility>
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

// Для UDP каждый экземпляр занимает один свободный порт из общего диапазона.
// Это позволяет избежать неоднозначной доставки при повторном bind в Windows.
constexpr int UdpBase = 45450, UdpCount = 10;
constexpr size_t MaxFrame = 16384;
std::atomic<bool> running{true};
std::mutex outputMutex;
std::ofstream errorLog;

std::string timestamp() {
    auto t = std::time(nullptr); std::tm tm{};
#ifdef _WIN32
    localtime_s(&tm, &t);
#else
    localtime_r(&t, &tm);
#endif
    std::ostringstream s; s << std::put_time(&tm, "%Y-%m-%d %H:%M:%S"); return s.str();
}
void print(const std::string& text) {
    std::lock_guard<std::mutex> lock(outputMutex);
    std::cout << text << std::endl;
}
void logError(const std::string& text) {
    std::lock_guard<std::mutex> lock(outputMutex);
    auto line = "[" + timestamp() + "] ERROR: " + text;
    if (errorLog) errorLog << line << std::endl;
    std::cerr << line << std::endl;
}
int netError() {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}
bool pending(int e) {
#ifdef _WIN32
    return e == WSAEWOULDBLOCK || e == WSAEINPROGRESS || e == WSAEALREADY;
#else
    return e == EAGAIN || e == EWOULDBLOCK || e == EINPROGRESS || e == EALREADY || e == EINTR;
#endif
}
void closeSocket(Socket s) {
    if (s == Invalid) return;
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}
// RAII: каждый сокет автоматически закрывается при выходе из области видимости.
struct Handle {
    Socket s = Invalid;
    explicit Handle(Socket value = Invalid): s(value) {}
    ~Handle() { closeSocket(s); }
    Handle(const Handle&) = delete;
    Handle& operator=(const Handle&) = delete;
    void reset(Socket value) { closeSocket(s); s = value; }
};
bool nonblock(Socket s) {
#ifdef _WIN32
    u_long mode = 1; return ioctlsocket(s, FIONBIO, &mode) == 0;
#else
    int flags = fcntl(s, F_GETFL, 0); return flags >= 0 && fcntl(s, F_SETFL, flags | O_NONBLOCK) == 0;
#endif
}
bool setOpt(Socket s, int key) {
    int one = 1; return setsockopt(s, SOL_SOCKET, key, reinterpret_cast<const char*>(&one), sizeof(one)) == 0;
}
sockaddr_in address(const std::string& ip, int port) {
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(static_cast<uint16_t>(port));
    if (inet_pton(AF_INET, ip.c_str(), &a.sin_addr) != 1) throw std::runtime_error("Некорректный IPv4: " + ip);
    return a;
}
std::string ipText(const sockaddr_in& a) {
    char buf[INET_ADDRSTRLEN]{}; return inet_ntop(AF_INET, &a.sin_addr, buf, sizeof(buf)) ? buf : "?";
}
// select ожидает готовности не более 100 мс, чтобы поток мог заметить остановку.
bool ready(Socket s, bool write, Clock::time_point deadline) {
    while (running && Clock::now() < deadline) {
        fd_set f, ex; FD_ZERO(&f); FD_ZERO(&ex); FD_SET(s, &f); FD_SET(s, &ex);
        timeval tv{}; tv.tv_usec = 100000;
#ifdef _WIN32
        int n = select(0, write ? nullptr : &f, write ? &f : nullptr, &ex, &tv);
#else
        int n = select(s + 1, write ? nullptr : &f, write ? &f : nullptr, &ex, &tv);
#endif
        if (n > 0) return true;
        if (n < 0 && !pending(netError())) return false;
    }
    return false;
}
bool transfer(Socket s, char* data, size_t count, bool write, Clock::time_point deadline) {
    while (count && running && Clock::now() < deadline) {
        if (!ready(s, write, deadline)) return false;
        int n = write ? send(s, data, static_cast<int>(count), 0) : recv(s, data, static_cast<int>(count), 0);
        if (n > 0) { data += n; count -= static_cast<size_t>(n); }
        else if (n == 0 || !pending(netError())) return false;
    }
    return count == 0;
}
bool sendFrame(Socket s, std::string data, Clock::time_point deadline) {
    uint32_t len = htonl(static_cast<uint32_t>(data.size()));
    return transfer(s, reinterpret_cast<char*>(&len), sizeof(len), true, deadline)
        && transfer(s, data.data(), data.size(), true, deadline);
}
bool receiveFrame(Socket s, std::string& data, Clock::time_point deadline) {
    uint32_t len = 0;
    if (!transfer(s, reinterpret_cast<char*>(&len), sizeof(len), false, deadline)) return false;
    len = ntohl(len); if (!len || len > MaxFrame) return false;
    data.resize(len); return transfer(s, data.data(), data.size(), false, deadline);
}
bool connectTo(Socket s, const sockaddr_in& a, Clock::time_point deadline) {
    if (connect(s, reinterpret_cast<const sockaddr*>(&a), sizeof(a)) == 0) return true;
    if (!pending(netError()) || !ready(s, true, deadline)) return false;
    int error = 0; AddrLen len = sizeof(error);
    return getsockopt(s, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&error), &len) == 0 && error == 0;
}
std::string clean(std::string text) {
    // Исключаем управляющие символы, способные менять отображение консоли.
    for (char& c : text) if (static_cast<unsigned char>(c) < 32 || c == 127) c = ' ';
    return text;
}
std::string trim(std::string s) {
    auto a = s.find_first_not_of(" \t\r\n"); if (a == std::string::npos) return "";
    return s.substr(a, s.find_last_not_of(" \t\r\n") - a + 1);
}
int parsePort(const std::string& s, bool allowZero = false) {
    size_t pos = 0; int n = std::stoi(s, &pos);
    if (pos != s.size() || n < (allowZero ? 0 : 1) || n > 65535) throw std::runtime_error("Некорректный порт: " + s);
    return n;
}
struct Config { std::string name = "User", ip = "0.0.0.0"; int port = 0; };
Config readConfig(const std::string& path, bool required) {
    Config c; std::ifstream f(path);
    if (!f && required) throw std::runtime_error("Не удалось открыть " + path);
    std::string line;
    while (std::getline(f, line)) {
        if (line.rfind("\xEF\xBB\xBF", 0) == 0) line.erase(0, 3);
        line = trim(line); if (line.empty() || line[0] == '#' || line[0] == ';') continue;
        auto eq = line.find('='); if (eq == std::string::npos) throw std::runtime_error("Ошибка config.ini: " + line);
        auto key = trim(line.substr(0,eq)), value = trim(line.substr(eq+1));
        if (key == "name") c.name = clean(value);
        else if (key == "ip") c.ip = value == "auto" ? "0.0.0.0" : value;
        else if (key == "port") c.port = value == "auto" ? 0 : parsePort(value, true);
        else throw std::runtime_error("Неизвестный параметр: " + key);
    }
    if (c.name.empty() || c.name.size() > 80) throw std::runtime_error("Имя: от 1 до 80 байт");
    address(c.ip, c.port); return c;
}
struct Peer { int number; std::string name, ip; int port; Clock::time_point seen; };
struct Job { Peer peer; std::string text; };
class Messenger {
    Config cfg;
    std::string id;
    int tcpPort = 0, udpPort = 0, nextNumber = 1;
    Handle tcp, udp;
    std::mutex peersMutex, queueMutex;
    std::condition_variable queueCv;
    std::map<std::string, Peer> peers;
    std::deque<Job> jobs;
    std::vector<std::thread> workers;

    void remember(const std::string& packet, const sockaddr_in& from) {
        std::istringstream s(packet); std::string magic, key, port, name, ip;
        if (!std::getline(s,magic) || magic != "P2PLAB3" || !std::getline(s,key) ||
            !std::getline(s,port) || !std::getline(s,name) || !std::getline(s,ip)) return;
        if (key == id || key.empty() || key.size() > 80 || name.empty() || name.size() > 80) return;
        int p;
        try { p = parsePort(port); } catch (...) { return; }
        // В LAN адрес берётся из UDP-пакета, а не из произвольного текста.
        // Явно заданный адрес нужен для локального теста с конкретным интерфейсом.
        std::string source = ipText(from);
        if (source == "127.0.0.1" && ip != "0.0.0.0" && ip != source) {
            try { address(ip,p); } catch (...) { return; }
            source = ip;
        }
        if (source == "?") return;
        bool added = false; Peer current{};
        {
            std::lock_guard<std::mutex> lock(peersMutex);
            auto it = peers.find(key);
            if (it == peers.end()) {
                if (peers.size() >= 256) return;
                current = Peer{nextNumber++, clean(name), source, p, Clock::now()};
                peers.emplace(key,current); added = true;
            } else {
                auto& v = it->second;
                // Для двух экземпляров на одном ПК предпочитаем loopback.
                if (v.ip != "127.0.0.1" || source == "127.0.0.1") v.ip = source;
                v.port = p; v.name = clean(name); v.seen = Clock::now();
            }
        }
        if (added) print("[" + timestamp() + "] Найден узел #" + std::to_string(current.number) + ": " + current.name + " (" + current.ip + ":" + std::to_string(p) + ")");
    }
    void discovery() {
        auto next = Clock::now(); bool warned = false;
        std::string hello = "P2PLAB3\n" + id + "\n" + std::to_string(tcpPort) + "\n" + cfg.name + "\n" + cfg.ip;
        while (running) {
            if (Clock::now() >= next) {
                bool broadcastOk = false; int broadcastError = 0;
                for (int p = UdpBase; p < UdpBase + UdpCount; ++p) {
                    auto a = address("255.255.255.255", p);
                    if (sendto(udp.s, hello.data(), static_cast<int>(hello.size()), 0, reinterpret_cast<sockaddr*>(&a), sizeof(a)) >= 0) broadcastOk = true;
                    else broadcastError = netError();
                    // Дополнительное обнаружение для двух процессов на одном ПК.
                    // Отправка только на локальный компьютер, не сканирование сети.
                    a = address("127.0.0.1", p);
                    sendto(udp.s, hello.data(), static_cast<int>(hello.size()), 0, reinterpret_cast<sockaddr*>(&a), sizeof(a));
                }
                if (!broadcastOk && !warned) { logError("UDP broadcast: код " + std::to_string(broadcastError)); warned = true; }
                if (broadcastOk) warned = false;
                next = Clock::now() + 2s;
                std::vector<std::string> expired;
                { std::lock_guard<std::mutex> lock(peersMutex);
                  for (auto it = peers.begin(); it != peers.end();) {
                      if (Clock::now() - it->second.seen > 8s) { expired.push_back(it->second.name); it = peers.erase(it); }
                      else ++it;
                  }
                }
                for (const auto& n : expired) print("[" + timestamp() + "] Узел недоступен: " + n);
            }
            if (!ready(udp.s,false,Clock::now()+100ms)) continue;
            char buf[512]; sockaddr_in from{}; AddrLen size = sizeof(from);
            int n = recvfrom(udp.s,buf,sizeof(buf),0,reinterpret_cast<sockaddr*>(&from),&size);
            if (n > 0) remember(std::string(buf,static_cast<size_t>(n)), from);
            else if (n < 0 && !pending(netError())) {
#ifdef _WIN32
                // UDP unicast на незанятый локальный порт может дать ICMP reset.
                if (netError() == WSAECONNRESET) continue;
#endif
                logError("UDP recvfrom: код " + std::to_string(netError()));
                std::this_thread::sleep_for(100ms);
            }
        }
    }
    void receiveLoop() {
        while (running) {
            if (!ready(tcp.s,false,Clock::now()+100ms)) continue;
            sockaddr_in from{}; AddrLen len = sizeof(from);
            Handle client(accept(tcp.s,reinterpret_cast<sockaddr*>(&from),&len));
            if (client.s == Invalid) { if (!pending(netError()) && running) logError("TCP accept: код " + std::to_string(netError())); continue; }
            if (!nonblock(client.s)) { logError("Не удалось настроить входящий сокет"); continue; }
            std::string payload; auto deadline = Clock::now()+3s;
            if (!receiveFrame(client.s,payload,deadline)) { if (running) logError("Неполное/некорректное TCP-сообщение от " + ipText(from)); continue; }
            auto split = payload.find('\n');
            if (split == std::string::npos || split == 0 || split > 80 || split+1 == payload.size()) { logError("Неверный формат сообщения"); continue; }
            print("[" + timestamp() + "] ВХОДЯЩЕЕ от " + clean(payload.substr(0,split)) + ": " + clean(payload.substr(split+1)));
            char ack = 'K';
            if (!transfer(client.s,&ack,1,true,Clock::now()+1s) && running) logError("Не удалось отправить подтверждение");
        }
    }
    void sendLoop() {
        while (running) {
            Job job;
            { std::unique_lock<std::mutex> lock(queueMutex);
              queueCv.wait(lock,[this]{ return !running.load() || !jobs.empty(); });
              if (!running) break;
              job=std::move(jobs.front()); jobs.pop_front();
            }
            Handle client(socket(AF_INET,SOCK_STREAM,IPPROTO_TCP));
            auto deadline=Clock::now()+3s;
            bool ok=client.s!=Invalid && nonblock(client.s) &&
                connectTo(client.s,address(job.peer.ip,job.peer.port),deadline) &&
                sendFrame(client.s,cfg.name+"\n"+job.text,deadline);
            char ack=0;
            if (ok) ok=transfer(client.s,&ack,1,false,deadline) && ack=='K';
            if (ok) print("["+timestamp()+"] ИСХОДЯЩЕЕ для "+job.peer.name+": "+job.text+" [доставлено]");
            else if (running) logError("Нет подтверждения доставки для "+job.peer.name+" ("+job.peer.ip+":"+std::to_string(job.peer.port)+")");
        }
    }
public:
    explicit Messenger(Config c): cfg(std::move(c)) {
        std::random_device r; std::ostringstream s; s << std::hex << r() << '-' << r() << '-' << Clock::now().time_since_epoch().count(); id = s.str();
    }
    ~Messenger() { stop(); }
    void start() {
        tcp.reset(socket(AF_INET,SOCK_STREAM,IPPROTO_TCP));
        if (tcp.s == Invalid) throw std::runtime_error("TCP socket: " + std::to_string(netError()));
#ifdef _WIN32
        if (!setOpt(tcp.s,SO_EXCLUSIVEADDRUSE)) throw std::runtime_error("TCP SO_EXCLUSIVEADDRUSE");
#endif
        auto a = address(cfg.ip,cfg.port);
        if (bind(tcp.s,reinterpret_cast<sockaddr*>(&a),sizeof(a)) != 0 || listen(tcp.s,16) != 0 || !nonblock(tcp.s))
            throw std::runtime_error("Не удалось запустить TCP: код " + std::to_string(netError()));
        AddrLen len = sizeof(a); if (getsockname(tcp.s,reinterpret_cast<sockaddr*>(&a),&len) != 0) throw std::runtime_error("getsockname");
        tcpPort = ntohs(a.sin_port);
        for (int p = UdpBase; p < UdpBase+UdpCount; ++p) {
            udp.reset(socket(AF_INET,SOCK_DGRAM,IPPROTO_UDP));
            if (udp.s == Invalid) continue;
#ifdef _WIN32
            if (!setOpt(udp.s,SO_EXCLUSIVEADDRUSE)) continue;
#endif
            a = address("0.0.0.0",p);
            if (bind(udp.s,reinterpret_cast<sockaddr*>(&a),sizeof(a)) == 0 && setOpt(udp.s,SO_BROADCAST) && nonblock(udp.s)) { udpPort=p; break; }
        }
        if (!udpPort) throw std::runtime_error("Нет свободного UDP-порта обнаружения");
        print("P2P-мессенджер | " + cfg.name + " | TCP " + cfg.ip + ":" + std::to_string(tcpPort) + " | UDP " + std::to_string(udpPort));
        print("Команды: /peers, /send НОМЕР текст, /quit");
        workers.emplace_back([this]{ discovery(); });
        workers.emplace_back([this]{ receiveLoop(); });
        workers.emplace_back([this]{ sendLoop(); });
    }
    void list() {
        std::ostringstream s; s << "Узлы сети:";
        { std::lock_guard<std::mutex> lock(peersMutex);
          if (peers.empty()) s << " пока никого нет";
          for (const auto& e : peers) { const auto& p=e.second; s << "\n#" << p.number << " " << p.name << " " << p.ip << ':' << p.port; }
        }
        print(s.str());
    }
    void enqueue(int number,std::string text) {
        if (text.empty() || text.size()+cfg.name.size()+1 > MaxFrame) { print("Пустое или слишком длинное сообщение"); return; }
        Peer target{}; bool found=false;
        { std::lock_guard<std::mutex> lock(peersMutex);
          for (const auto& e:peers) if (e.second.number==number) { target=e.second; found=true; break; }
        }
        if (!found) { print("Узел не найден. Используй /peers"); return; }
        { std::lock_guard<std::mutex> lock(queueMutex);
          if (jobs.size() >= 100) { print("Очередь заполнена"); return; }
          jobs.push_back(Job{target,clean(text)});
        }
        queueCv.notify_one();
    }
    void stop() {
        { std::lock_guard<std::mutex> lock(queueMutex); running=false; }
        queueCv.notify_all();
        for (auto& t:workers) if (t.joinable()) t.join();
        workers.clear(); tcp.reset(Invalid); udp.reset(Invalid);
    }
};
int main(int argc,char** argv) {
#ifdef _WIN32
    SetConsoleCP(CP_UTF8); SetConsoleOutputCP(CP_UTF8);
    WSADATA wsa{}; int status=WSAStartup(MAKEWORD(2,2),&wsa);
    unsigned long pid=GetCurrentProcessId();
#else
    std::signal(SIGPIPE,SIG_IGN); int status=0; auto pid=getpid();
#endif
    std::string logPath="errors_"+std::to_string(pid)+".log";
    errorLog.open(logPath,std::ios::app);
    if (!errorLog) std::cerr << "Не удалось открыть журнал ошибок\n";
    if (status != 0) { logError("WSAStartup: " + std::to_string(status)); return 1; }
    int exitCode=0;
    try {
        auto c=readConfig(argc>1 ? argv[1] : "config.ini",argc>1);
        if (argc>2) c.name=clean(argv[2]);
        if (c.name.empty() || c.name.size()>80) throw std::runtime_error("Некорректное имя");
        Messenger app(c); app.start(); print("Журнал ошибок: " + logPath);
        std::string line;
        while (std::getline(std::cin,line)) {
            line=trim(line);
            if (line=="/quit") break;
            if (line=="/peers") app.list();
            else if (line.rfind("/send ",0)==0) {
                std::istringstream s(line.substr(6)); int n=0; std::string text;
                if (s>>n && n>0) { std::getline(s,text); app.enqueue(n,trim(text)); }
                else print("Пример: /send 1 Привет!");
            } else if (!line.empty()) print("Команды: /peers, /send НОМЕР текст, /quit");
        }
        app.stop(); print("Работа завершена. Все потоки остановлены.");
    } catch (const std::exception& e) { logError(e.what()); exitCode=1; }
#ifdef _WIN32
    WSACleanup();
#endif
    return exitCode;
}
