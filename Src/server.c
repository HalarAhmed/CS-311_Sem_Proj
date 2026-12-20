#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/select.h>
#include <signal.h>
#include <time.h>
#include <errno.h>
#include <stdarg.h>
#include <fcntl.h>
#include <sys/time.h>

#define PORT 8081
#define MAX_CLIENTS 30
#define MAX_ROOMS 10
#define MAX_USERNAME 32
#define MAX_PASS 32
#define BUFFER_SIZE 1024
#define THREAD_POOL_SIZE 10
#define QUEUE_SIZE 100

#define MSG_BROADCAST 0
#define MSG_PRIVATE 1
#define MSG_SYSTEM 2
#define MSG_LIST_ROOMS 3
#define MSG_LIST_USERS 4
#define MSG_AUTH 5
#define MSG_AUTH_RESP 6

#define TASK_NEW_CONN 0
#define TASK_CLIENT_RD 1

typedef struct
{
    int type;
    char sender[MAX_USERNAME];
    char receiver[MAX_USERNAME];
    char content[BUFFER_SIZE];
    time_t timestamp;
} ChatMsg;

typedef struct
{
    int socket;
    char username[MAX_USERNAME];
    char room[MAX_USERNAME];
    int authenticated;
    int task_pending; // NEW: prevents duplicate tasks
    time_t last_activity;
    int msg_count;
    time_t rate_start;
} Client;

typedef struct
{
    char name[MAX_USERNAME];
    int members[MAX_CLIENTS];
    int count;
    pthread_mutex_t lock;
    FILE *log;
} Room;

typedef struct
{
    int type;
    int socket;
} Task;

typedef struct
{
    Task tasks[QUEUE_SIZE];
    int front, rear, size;
    pthread_mutex_t lock;
    sem_t full, empty;
} TaskQueue;

Client clients[MAX_CLIENTS];
Room rooms[MAX_ROOMS];
int room_count = 0;
pthread_mutex_t client_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t room_lock = PTHREAD_MUTEX_INITIALIZER;
sem_t conn_sem;
FILE *server_log;
int server_sock;
TaskQueue tq;
pthread_t pool[THREAD_POOL_SIZE];
volatile int running = 1;

void init_state();
void init_queue();
void enqueue(Task t);
Task dequeue();
void *worker(void *arg);
void process_new_conn(int sock);
void process_client_msg(int sock);
void disconnect_client(int idx);
void broadcast_to_room(const char *room, ChatMsg *msg, int exclude_sock);
void send_private(const char *sender, const char *receiver, const char *text);
int auth_user(int sock, const char *user, const char *pass);
void log_event(const char *fmt, ...);
void cleanup();

void init_state()
{
    memset(clients, 0, sizeof(clients));
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        clients[i].socket = -1;
        clients[i].task_pending = 0;
    }
    memset(rooms, 0, sizeof(rooms));
    sem_init(&conn_sem, 0, MAX_CLIENTS);
    system("mkdir -p logs");
    server_log = fopen("logs/server.log", "a");
    strcpy(rooms[0].name, "General");
    rooms[0].log = fopen("logs/room_General.log", "a");
    room_count = 1;
    log_event("Server initialized");
}

void init_queue()
{
    tq.front = tq.rear = tq.size = 0;
    pthread_mutex_init(&tq.lock, NULL);
    sem_init(&tq.full, 0, 0);
    sem_init(&tq.empty, 0, QUEUE_SIZE);
}

void enqueue(Task t)
{
    sem_wait(&tq.empty);
    pthread_mutex_lock(&tq.lock);
    tq.tasks[tq.rear] = t;
    tq.rear = (tq.rear + 1) % QUEUE_SIZE;
    tq.size++;
    pthread_mutex_unlock(&tq.lock);
    sem_post(&tq.full);
}

Task dequeue()
{
    sem_wait(&tq.full);
    pthread_mutex_lock(&tq.lock);
    Task t = tq.tasks[tq.front];
    tq.front = (tq.front + 1) % QUEUE_SIZE;
    tq.size--;
    pthread_mutex_unlock(&tq.lock);
    sem_post(&tq.empty);
    return t;
}

void *worker(void *arg)
{
    while (running)
    {
        Task t = dequeue();
        if (!running)
            break;
        if (t.type == TASK_NEW_CONN)
            process_new_conn(t.socket);
        else if (t.type == TASK_CLIENT_RD)
            process_client_msg(t.socket);
    }
    return NULL;
}

void add_to_room(int client_idx, const char *room_name)
{
    for (int r = 0; r < room_count; r++)
    {
        if (strcmp(rooms[r].name, room_name) == 0)
        {
            pthread_mutex_lock(&rooms[r].lock);
            if (rooms[r].count < MAX_CLIENTS)
                rooms[r].members[rooms[r].count++] = clients[client_idx].socket;
            pthread_mutex_unlock(&rooms[r].lock);
            break;
        }
    }
}

void remove_from_room(int client_idx)
{
    pthread_mutex_lock(&client_lock);
    if (clients[client_idx].room[0] == 0)
    {
        pthread_mutex_unlock(&client_lock);
        return;
    }
    char room_name[MAX_USERNAME];
    strcpy(room_name, clients[client_idx].room);
    int sock_to_remove = clients[client_idx].socket;
    pthread_mutex_unlock(&client_lock);

    for (int r = 0; r < room_count; r++)
    {
        if (strcmp(rooms[r].name, room_name) == 0)
        {
            pthread_mutex_lock(&rooms[r].lock);
            for (int i = 0; i < rooms[r].count; i++)
            {
                if (rooms[r].members[i] == sock_to_remove)
                {
                    for (int j = i; j < rooms[r].count - 1; j++)
                        rooms[r].members[j] = rooms[r].members[j + 1];
                    rooms[r].count--;
                    break;
                }
            }
            pthread_mutex_unlock(&rooms[r].lock);
            break;
        }
    }

    pthread_mutex_lock(&client_lock);
    clients[client_idx].room[0] = 0;
    pthread_mutex_unlock(&client_lock);
}

void process_new_conn(int sock)
{
    sem_wait(&conn_sem);
    struct timeval tv;
    tv.tv_sec = 10;
    tv.tv_usec = 0;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    ChatMsg msg;
    memset(&msg, 0, sizeof(msg));
    int n = recv(sock, &msg, sizeof(msg), 0);

    if (n != sizeof(msg) || msg.type != MSG_AUTH)
    {
        log_event("Invalid authentication attempt or timeout");
        close(sock);
        sem_post(&conn_sem);
        return;
    }

    char user[MAX_USERNAME], pass[MAX_PASS];
    memset(user, 0, sizeof(user));
    memset(pass, 0, sizeof(pass));
    if (sscanf(msg.content, "%31s %31s", user, pass) != 2)
    {
        log_event("Malformed authentication data");
        msg.type = MSG_AUTH_RESP;
        strcpy(msg.content, "FAILED");
        send(sock, &msg, sizeof(msg), 0);
        close(sock);
        sem_post(&conn_sem);
        return;
    }

    if (!auth_user(sock, user, pass))
    {
        msg.type = MSG_AUTH_RESP;
        strcpy(msg.content, "FAILED");
        send(sock, &msg, sizeof(msg), 0);
        log_event("Authentication failed for user: %s", user);
        close(sock);
        sem_post(&conn_sem);
        return;
    }

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    pthread_mutex_lock(&client_lock);
    int idx = -1;
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].socket == -1)
        {
            idx = i;
            break;
        }
    }
    if (idx == -1)
    {
        pthread_mutex_unlock(&client_lock);
        msg.type = MSG_AUTH_RESP;
        strcpy(msg.content, "SERVER_FULL");
        send(sock, &msg, sizeof(msg), 0);
        close(sock);
        sem_post(&conn_sem);
        return;
    }
    clients[idx].socket = sock;
    strcpy(clients[idx].username, user);
    clients[idx].room[0] = 0;
    clients[idx].authenticated = 1;
    clients[idx].task_pending = 0;
    clients[idx].last_activity = time(NULL);
    clients[idx].msg_count = 0;
    clients[idx].rate_start = time(NULL);
    pthread_mutex_unlock(&client_lock);

    msg.type = MSG_AUTH_RESP;
    strcpy(msg.content, "SUCCESS");
    send(sock, &msg, sizeof(msg), 0);

    pthread_mutex_lock(&room_lock);
    add_to_room(idx, "General");
    pthread_mutex_unlock(&room_lock);
    pthread_mutex_lock(&client_lock);
    strcpy(clients[idx].room, "General");
    pthread_mutex_unlock(&client_lock);

    printf("\033[1;32m[+] %s has joined the chat\033[0m\n", user);
    log_event("%s connected", user);

    ChatMsg join_msg;
    memset(&join_msg, 0, sizeof(join_msg));
    join_msg.type = MSG_SYSTEM;
    strcpy(join_msg.sender, "SERVER");
    snprintf(join_msg.content, BUFFER_SIZE, "%s has joined the room.", user);
    join_msg.timestamp = time(NULL);
    broadcast_to_room("General", &join_msg, -1);
}

void process_client_msg(int sock)
{
    pthread_mutex_lock(&client_lock);
    int idx = -1;
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].socket == sock && clients[i].authenticated)
        {
            idx = i;
            break;
        }
    }
    if (idx == -1)
    {
        pthread_mutex_unlock(&client_lock);
        return;
    }
    Client c = clients[idx];
    pthread_mutex_unlock(&client_lock);

    ChatMsg msg;
    memset(&msg, 0, sizeof(msg));
    int n = recv(sock, &msg, sizeof(msg), MSG_DONTWAIT);
    if (n == 0)
    {
        disconnect_client(idx);
        return;
    }
    else if (n < 0)
    {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
        {
            // Clear task_pending so future data can be queued
            pthread_mutex_lock(&client_lock);
            clients[idx].task_pending = 0;
            pthread_mutex_unlock(&client_lock);
            return;
        }
        else
        {
            disconnect_client(idx);
            return;
        }
    }

    time_t now = time(NULL);
    pthread_mutex_lock(&client_lock);
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].socket == sock && clients[i].authenticated)
        {
            clients[i].last_activity = now;
            clients[i].task_pending = 0; // Clear flag after processing

            if (now - clients[i].rate_start > 5)
            {
                clients[i].rate_start = now;
                clients[i].msg_count = 0;
            }
            if (clients[i].msg_count++ > 20)
            {
                pthread_mutex_unlock(&client_lock);
                ChatMsg warn;
                memset(&warn, 0, sizeof(warn));
                warn.type = MSG_SYSTEM;
                strcpy(warn.sender, "SERVER");
                strcpy(warn.content, "Rate limit exceeded. Slow down.");
                send(sock, &warn, sizeof(warn), 0);
                return;
            }
            break;
        }
    }
    pthread_mutex_unlock(&client_lock);

    msg.timestamp = now;
    strcpy(msg.sender, c.username);

    switch (msg.type)
    {
    case MSG_BROADCAST:
        if (c.room[0])
        {
            for (int r = 0; r < room_count; r++)
            {
                if (strcmp(rooms[r].name, c.room) == 0)
                {
                    pthread_mutex_lock(&rooms[r].lock);
                    if (rooms[r].log)
                    {
                        fprintf(rooms[r].log, "[%s] %s: %s\n", ctime(&now), c.username, msg.content);
                        fflush(rooms[r].log);
                    }
                    pthread_mutex_unlock(&rooms[r].lock);
                    break;
                }
            }
            broadcast_to_room(c.room, &msg, sock);
        }
        break;
    case MSG_PRIVATE:
        send_private(c.username, msg.receiver, msg.content);
        break;
    case MSG_LIST_ROOMS:
    {
        ChatMsg resp;
        memset(&resp, 0, sizeof(resp));
        resp.type = MSG_LIST_ROOMS;
        char list[BUFFER_SIZE] = "Available rooms:\n";
        pthread_mutex_lock(&room_lock);
        for (int i = 0; i < room_count; i++)
        {
            char line[100];
            snprintf(line, sizeof(line), "- %s (%d)\n", rooms[i].name, rooms[i].count);
            strcat(list, line);
        }
        pthread_mutex_unlock(&room_lock);
        strcpy(resp.content, list);
        send(sock, &resp, sizeof(resp), 0);
        break;
    }
    case MSG_LIST_USERS:
    {
        ChatMsg resp;
        memset(&resp, 0, sizeof(resp));
        resp.type = MSG_LIST_USERS;
        char list[BUFFER_SIZE] = "Online users:\n";
        pthread_mutex_lock(&client_lock);
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            if (clients[i].authenticated)
            {
                char line[100];
                snprintf(line, sizeof(line), "- %s (in %s)\n",
                         clients[i].username,
                         clients[i].room[0] ? clients[i].room : "none");
                strcat(list, line);
            }
        }
        pthread_mutex_unlock(&client_lock);
        strcpy(resp.content, list);
        send(sock, &resp, sizeof(resp), 0);
        break;
    }
    case MSG_SYSTEM:
        if (strncmp(msg.content, "/join ", 6) == 0)
        {
            char *room = msg.content + 6;
            pthread_mutex_lock(&room_lock);
            int room_exists = 0;
            for (int r = 0; r < room_count; r++)
            {
                if (strcmp(rooms[r].name, room) == 0)
                {
                    room_exists = 1;
                    break;
                }
            }
            pthread_mutex_unlock(&room_lock);
            if (!room_exists)
            {
                ChatMsg err;
                memset(&err, 0, sizeof(err));
                err.type = MSG_SYSTEM;
                strcpy(err.sender, "SERVER");
                snprintf(err.content, BUFFER_SIZE, "Room '%s' does not exist.", room);
                send(sock, &err, sizeof(err), 0);
                break;
            }
            remove_from_room(idx);
            pthread_mutex_lock(&client_lock);
            strcpy(clients[idx].room, room);
            pthread_mutex_unlock(&client_lock);
            pthread_mutex_lock(&room_lock);
            add_to_room(idx, room);
            pthread_mutex_unlock(&room_lock);
            printf("\033[1;33m[!] %s joined room %s\033[0m\n", c.username, room);
            log_event("%s joined room %s", c.username, room);
            ChatMsg noti;
            memset(&noti, 0, sizeof(noti));
            noti.type = MSG_SYSTEM;
            strcpy(noti.sender, "SERVER");
            snprintf(noti.content, BUFFER_SIZE, "%s has joined %s.", c.username, room);
            broadcast_to_room(room, &noti, -1);
            snprintf(noti.content, BUFFER_SIZE, "You joined %s.", room);
            send(sock, &noti, sizeof(noti), 0);
        }
        else if (strcmp(msg.content, "/leave") == 0)
        {
            if (c.room[0])
            {
                printf("\033[1;33m[!] %s left room %s\033[0m\n", c.username, c.room);
                ChatMsg noti;
                memset(&noti, 0, sizeof(noti));
                noti.type = MSG_SYSTEM;
                strcpy(noti.sender, "SERVER");
                snprintf(noti.content, BUFFER_SIZE, "%s has left %s.", c.username, c.room);
                broadcast_to_room(c.room, &noti, -1);
                remove_from_room(idx);
                pthread_mutex_lock(&client_lock);
                clients[idx].room[0] = 0;
                pthread_mutex_unlock(&client_lock);
            }
        }
        else if (strncmp(msg.content, "/create ", 8) == 0)
        {
            char *room_name = msg.content + 8;
            pthread_mutex_lock(&room_lock);
            if (room_count < MAX_ROOMS)
            {
                int exists = 0;
                for (int i = 0; i < room_count; i++)
                {
                    if (strcmp(rooms[i].name, room_name) == 0)
                    {
                        exists = 1;
                        break;
                    }
                }
                if (!exists)
                {
                    strcpy(rooms[room_count].name, room_name);
                    char logname[64];
                    snprintf(logname, sizeof(logname), "logs/room_%s.log", room_name);
                    rooms[room_count].log = fopen(logname, "a");
                    rooms[room_count].count = 0;
                    room_count++;
                    printf("\033[1;36m[*] Room '%s' created by %s\033[0m\n", room_name, c.username);
                    log_event("Room '%s' created by %s", room_name, c.username);
                    ChatMsg noti;
                    memset(&noti, 0, sizeof(noti));
                    noti.type = MSG_SYSTEM;
                    strcpy(noti.sender, "SERVER");
                    snprintf(noti.content, BUFFER_SIZE, "Room '%s' created successfully.", room_name);
                    send(sock, &noti, sizeof(noti), 0);
                }
                else
                {
                    ChatMsg noti;
                    memset(&noti, 0, sizeof(noti));
                    noti.type = MSG_SYSTEM;
                    strcpy(noti.sender, "SERVER");
                    snprintf(noti.content, BUFFER_SIZE, "Room '%s' already exists.", room_name);
                    send(sock, &noti, sizeof(noti), 0);
                }
            }
            else
            {
                ChatMsg noti;
                memset(&noti, 0, sizeof(noti));
                noti.type = MSG_SYSTEM;
                strcpy(noti.sender, "SERVER");
                strcpy(noti.content, "Maximum number of rooms reached.");
                send(sock, &noti, sizeof(noti), 0);
            }
            pthread_mutex_unlock(&room_lock);
        }
        break;
    default:
        break;
    }
}

void disconnect_client(int idx)
{
    pthread_mutex_lock(&client_lock);
    if (clients[idx].socket == -1)
    {
        pthread_mutex_unlock(&client_lock);
        return;
    }
    int sock = clients[idx].socket;
    char name[MAX_USERNAME];
    strcpy(name, clients[idx].username);
    char room[MAX_USERNAME];
    strcpy(room, clients[idx].room);
    clients[idx].socket = -1;
    clients[idx].authenticated = 0;
    clients[idx].task_pending = 0;
    clients[idx].room[0] = 0;
    pthread_mutex_unlock(&client_lock);

    if (room[0])
    {
        // Remove from room before broadcasting (use the saved room name)
        for (int r = 0; r < room_count; r++)
        {
            if (strcmp(rooms[r].name, room) == 0)
            {
                pthread_mutex_lock(&rooms[r].lock);
                for (int i = 0; i < rooms[r].count; i++)
                {
                    if (rooms[r].members[i] == sock)
                    {
                        for (int j = i; j < rooms[r].count - 1; j++)
                            rooms[r].members[j] = rooms[r].members[j + 1];
                        rooms[r].count--;
                        break;
                    }
                }
                pthread_mutex_unlock(&rooms[r].lock);
                break;
            }
        }

        ChatMsg leave;
        memset(&leave, 0, sizeof(leave));
        leave.type = MSG_SYSTEM;
        strcpy(leave.sender, "SERVER");
        snprintf(leave.content, BUFFER_SIZE, "%s has left the chat.", name);
        broadcast_to_room(room, &leave, -1);
    }
    close(sock);
    sem_post(&conn_sem);
    printf("\033[1;31m[-] %s disconnected\033[0m\n", name);
    log_event("%s disconnected", name);
}

void broadcast_to_room(const char *room_name, ChatMsg *msg, int exclude_sock)
{
    pthread_mutex_lock(&room_lock);
    for (int r = 0; r < room_count; r++)
    {
        if (strcmp(rooms[r].name, room_name) == 0)
        {
            pthread_mutex_lock(&rooms[r].lock);
            strcpy(msg->receiver, room_name);
            for (int i = 0; i < rooms[r].count; i++)
            {
                int s = rooms[r].members[i];
                if (s != exclude_sock && s > 0)
                    send(s, msg, sizeof(ChatMsg), 0);
            }
            pthread_mutex_unlock(&rooms[r].lock);
            break;
        }
    }
    pthread_mutex_unlock(&room_lock);
}

void send_private(const char *sender, const char *receiver, const char *text)
{
    ChatMsg msg;
    memset(&msg, 0, sizeof(msg));
    msg.type = MSG_PRIVATE;
    strcpy(msg.sender, sender);
    strcpy(msg.receiver, receiver);
    strcpy(msg.content, text);
    msg.timestamp = time(NULL);
    pthread_mutex_lock(&client_lock);
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].authenticated && strcmp(clients[i].username, receiver) == 0)
        {
            send(clients[i].socket, &msg, sizeof(msg), 0);
            for (int j = 0; j < MAX_CLIENTS; j++)
            {
                if (clients[j].authenticated && strcmp(clients[j].username, sender) == 0)
                {
                    send(clients[j].socket, &msg, sizeof(msg), 0);
                    break;
                }
            }
            break;
        }
    }
    pthread_mutex_unlock(&client_lock);
    log_event("PM from %s to %s: %s", sender, receiver, text);
}

int auth_user(int sock, const char *user, const char *pass)
{
    char fu[MAX_USERNAME], fp[MAX_PASS], line[128];
    int found = 0, match = 0;
    FILE *f = fopen("users.txt", "r");
    if (f)
    {
        while (fgets(line, sizeof(line), f))
        {
            if (sscanf(line, "%31s %31s", fu, fp) == 2)
            {
                if (strcmp(user, fu) == 0)
                {
                    found = 1;
                    match = (strcmp(pass, fp) == 0);
                    break;
                }
            }
        }
        fclose(f);
    }
    if (found)
        return match;
    f = fopen("users.txt", "a");
    if (!f)
        return 0;
    fprintf(f, "%s %s\n", user, pass);
    fclose(f);
    log_event("New user registered: %s", user);
    return 1;
}

void log_event(const char *fmt, ...)
{
    if (!server_log)
        return;
    va_list args;
    va_start(args, fmt);
    time_t now = time(NULL);
    fprintf(server_log, "[%s] ", ctime(&now));
    vfprintf(server_log, fmt, args);
    fprintf(server_log, "\n");
    fflush(server_log);
    va_end(args);
}

void cleanup()
{
    log_event("Server shutting down");
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        if (clients[i].socket != -1)
            close(clients[i].socket);
    }
    for (int i = 0; i < room_count; i++)
    {
        if (rooms[i].log)
            fclose(rooms[i].log);
    }
    if (server_log)
        fclose(server_log);
    close(server_sock);
}

void sig_handler(int sig)
{
    printf("\nShutting down...\n");
    running = 0;
    // Wake up all threads
    for (int i = 0; i < THREAD_POOL_SIZE; i++)
        sem_post(&tq.full);
    for (int i = 0; i < THREAD_POOL_SIZE; i++)
        pthread_join(pool[i], NULL);
    sem_destroy(&conn_sem);
    pthread_mutex_destroy(&client_lock);
    pthread_mutex_destroy(&room_lock);
    sem_destroy(&tq.full);
    sem_destroy(&tq.empty);
    pthread_mutex_destroy(&tq.lock);
    cleanup();
    exit(0);
}

int main()
{
    signal(SIGINT, sig_handler);
    signal(SIGTERM, sig_handler);
    init_state();
    init_queue();
    for (int i = 0; i < THREAD_POOL_SIZE; i++)
        pthread_create(&pool[i], NULL, worker, NULL);

    server_sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT);
    bind(server_sock, (struct sockaddr *)&addr, sizeof(addr));
    listen(server_sock, 10);
    printf("Server listening on port %d\n", PORT);

    fd_set readfds;
    int maxfd;
    while (running)
    {
        FD_ZERO(&readfds);
        FD_SET(server_sock, &readfds);
        maxfd = server_sock;
        pthread_mutex_lock(&client_lock);
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            if (clients[i].socket != -1)
            {
                FD_SET(clients[i].socket, &readfds);
                if (clients[i].socket > maxfd)
                    maxfd = clients[i].socket;
            }
        }
        pthread_mutex_unlock(&client_lock);

        struct timeval tv = {1, 0};
        int ret = select(maxfd + 1, &readfds, NULL, NULL, &tv);
        if (ret < 0)
        {
            if (errno == EINTR)
                continue;
            else
                break;
        }
        if (!running)
            break;

        if (FD_ISSET(server_sock, &readfds))
        {
            int new_sock = accept(server_sock, NULL, NULL);
            if (new_sock > 0)
            {
                Task t = {TASK_NEW_CONN, new_sock};
                enqueue(t);
            }
        }

        pthread_mutex_lock(&client_lock);
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            if (clients[i].socket != -1 && FD_ISSET(clients[i].socket, &readfds))
            {
                if (!clients[i].task_pending)
                {
                    clients[i].task_pending = 1;
                    Task t = {TASK_CLIENT_RD, clients[i].socket};
                    enqueue(t);
                }
            }
        }
        pthread_mutex_unlock(&client_lock);
    }

    running = 0;
    for (int i = 0; i < THREAD_POOL_SIZE; i++)
        sem_post(&tq.full);
    for (int i = 0; i < THREAD_POOL_SIZE; i++)
        pthread_join(pool[i], NULL);
    cleanup();
    return 0;
}